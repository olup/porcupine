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

// The hosted background slot does not displace interactive queries or the
// flush reservation. New attempts start only when both foreground paths are idle.
func (c *capacity) tryHostedBackground(ctx context.Context) (func(), bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil || c.background || c.active != 0 || c.waiting.Len() != 0 || c.liveFlushes != 0 {
		return nil, false
	}
	c.background = true
	return sync.OnceFunc(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.background = false
	}), true
}

// WaitHostedBackground yields at output boundaries without surrendering the
// attempt's slot, snapshot, or lease. Leave one interactive slot of headroom.
// The execution context still bounds time spent waiting.
func (r *Runtime) WaitHostedBackground(ctx context.Context) error {
	c := &r.capacity
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.liveFlushes == 0 && c.waiting.Len() == 0 && c.active < c.max-1 {
			return nil
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		c.mu.Lock()
	}
}

func (r *Runtime) backgroundSlotsUsed() float64 {
	c := &r.capacity
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.background {
		return 1
	}
	return 0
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
