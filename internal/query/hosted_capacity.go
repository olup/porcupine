package query

import (
	"context"
	"sync"
	"time"
)

const (
	hostedQueryMaxWait = 2 * time.Second
	// An eight-panel dashboard can queue while all read slots are busy.
	hostedQueryMinQueueSize = 8
)

// BeginLiveFlush reserves one worker slot for ingestion. Existing queries may
// finish in the background while the writer proceeds without waiting for them.
func (r *Runtime) BeginLiveFlush() func() {
	c := &r.capacity
	c.mu.Lock()
	c.liveFlushes++
	c.cancelPrefetch()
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

func (c *capacity) acquireHosted(ctx context.Context, maxWait time.Duration) (func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.hostedSlotAvailable() && c.waiting.Len() == 0 {
		return c.reserve(""), nil
	}
	if c.waiting.Len() >= max(hostedQueryMinQueueSize, 2*c.max) {
		activeQueryPhases(ctx).refuse("slot")
		return nil, errWorkerFull
	}

	wait, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	c.cancelPrefetch()
	waiter := c.waiting.PushBack(nil)
	defer func() {
		c.waiting.Remove(waiter)
		c.notifyWaiters()
	}()
	for {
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
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if wait.Err() != nil {
			activeQueryPhases(ctx).refuse("deadline")
			return nil, errWorkerFull
		}
		if c.waiting.Front() == waiter && c.hostedSlotAvailable() {
			return c.reserve(""), nil
		}
	}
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
