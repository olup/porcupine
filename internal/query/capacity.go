package query

import (
	"container/list"
	"context"
	"sync"

	"github.com/olup/porcupine/internal/apierr"
)

var errWorkerFull = apierr.New(429, "analytics query concurrency limit reached")
var errTenantFull = apierr.Detailed(429, "tenant_query_concurrency_limit", "tenant interactive query concurrency limit reached", "Wait for another query in this tenant to finish, then retry.", "")

type capacity struct {
	mu          sync.Mutex
	max         int
	active      int
	byTenant    map[string]int
	liveFlushes int
	background  bool
	waiting     list.List
	changed     chan struct{}
}

func (c *capacity) tryAcquire(tenant string, limit int) (func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tenant != "" && c.byTenant[tenant] >= limit {
		return nil, errTenantFull
	}
	if c.active >= c.max {
		return nil, errWorkerFull
	}
	return c.reserve(tenant), nil
}

// TryBackground grants at most one shared export/scheduled S3 reservation.
// Standalone jobs continue to occupy a slot in the interactive pool.
func (r *Runtime) TryBackground(ctx context.Context) (func(), bool) {
	c := &r.capacity
	if r.hosted != nil {
		return c.tryHostedBackground(ctx)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil || c.active != 0 || c.waiting.Len() != 0 || !c.hostedSlotAvailable() {
		return nil, false
	}
	return c.reserve(""), true
}

func (c *capacity) reserve(tenant string) func() {
	c.active++
	if tenant != "" {
		c.byTenant[tenant]++
	}
	return sync.OnceFunc(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.active--
		if tenant != "" {
			c.byTenant[tenant]--
			if c.byTenant[tenant] == 0 {
				delete(c.byTenant, tenant)
			}
		}
		c.notifyWaiters()
	})
}

func (r *Runtime) UsedSlots() int {
	r.capacity.mu.Lock()
	defer r.capacity.mu.Unlock()
	return r.capacity.active
}
