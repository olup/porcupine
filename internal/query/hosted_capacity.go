package query

import (
	"container/list"
	"context"
	"sync"
	"time"
)

const hostedQueryMaxWait = 2 * time.Second

type hostedQueue struct {
	projects list.List
	size     int
}

type hostedProjectWaiters struct {
	project string
	waiters list.List
}

type hostedWaiter struct {
	tenant      string
	tenantLimit int
	displaced   bool
}

// BeginLiveFlush reserves one worker slot for ingestion. Existing queries may
// finish in the background while the writer proceeds without waiting for them.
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

func (c *capacity) acquireHosted(ctx context.Context, project, tenant string, tenantLimit int, maxWait time.Duration) (func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.hostedSlotAvailable() && c.byTenant[tenant] < tenantLimit && c.nextHostedWaiter() == nil {
		return c.reserve(tenant), nil
	}
	waiter := &hostedWaiter{tenant: tenant, tenantLimit: tenantLimit}
	group, entry := c.queueHosted(project, waiter)
	if entry == nil {
		return nil, errWorkerFull
	}

	wait, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	projectWaiters := group.Value.(*hostedProjectWaiters)
	defer func() {
		if !waiter.displaced {
			projectWaiters.waiters.Remove(entry)
			c.waiting.size--
			if projectWaiters.waiters.Len() == 0 {
				c.waiting.projects.Remove(group)
			}
			c.notifyWaiters()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if waiter.displaced {
			return nil, errWorkerFull
		}
		if wait.Err() != nil {
			if c.byTenant[tenant] >= tenantLimit {
				return nil, errTenantFull
			}
			return nil, errWorkerFull
		}
		if c.hostedSlotAvailable() && projectWaiters.waiters.Front() == entry && c.nextHostedWaiter() == entry {
			c.waiting.projects.MoveToBack(group)
			return c.reserve(tenant), nil
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-wait.Done():
		case <-changed:
		}
		c.mu.Lock()
	}
}

func (c *capacity) nextHostedWaiter() *list.Element {
	for group := c.waiting.projects.Front(); group != nil; group = group.Next() {
		entry := group.Value.(*hostedProjectWaiters).waiters.Front()
		waiter := entry.Value.(*hostedWaiter)
		if c.byTenant[waiter.tenant] < waiter.tenantLimit {
			return entry
		}
	}
	return nil
}

func (c *capacity) queueHosted(project string, waiter *hostedWaiter) (group, entry *list.Element) {
	var longest *hostedProjectWaiters
	ownQueued := 0
	for node := c.waiting.projects.Front(); node != nil; node = node.Next() {
		pending := node.Value.(*hostedProjectWaiters)
		if pending.project == project {
			group = node
			ownQueued = pending.waiters.Len()
		}
		if longest == nil || pending.waiters.Len() > longest.waiters.Len() {
			longest = pending
		}
	}
	if c.waiting.size >= 2*c.max {
		// A burst may use the whole queue while it is alone. Replace a
		// request from the busiest project if the newcomer has a shorter queue.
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
		group = c.waiting.projects.PushBack(&hostedProjectWaiters{project: project})
	}
	c.waiting.size++
	entry = group.Value.(*hostedProjectWaiters).waiters.PushBack(waiter)
	return group, entry
}

func (c *capacity) hostedSlotAvailable() bool {
	limit := c.max
	if c.liveFlushes > 0 {
		limit--
	}
	return c.active < limit
}

func (c *capacity) notifyWaiters() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}
