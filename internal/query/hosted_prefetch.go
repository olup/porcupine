package query

import "context"

type speculativePrefetch struct {
	cancel context.CancelFunc
}

// TryPrefetch admits at most one speculative cache transfer on an idle worker.
// It takes no interactive permit, and starting a query or live flush cancels
// the transfer without waiting for it to return.
func (r *Runtime) TryPrefetch(parent context.Context) (context.Context, func(), bool) {
	c := &r.capacity
	c.mu.Lock()
	defer c.mu.Unlock()
	if parent.Err() != nil || c.prefetch.Load() != nil || c.active != 0 || c.waiting.Len() != 0 || c.liveFlushes != 0 {
		return nil, nil, false
	}
	ctx, cancel := context.WithCancel(parent)
	p := &speculativePrefetch{cancel: cancel}
	c.prefetch.Store(p)
	return ctx, func() {
		cancel()
		c.prefetch.CompareAndSwap(p, nil)
	}, true
}

func (c *capacity) cancelPrefetch() {
	if p := c.prefetch.Load(); p != nil {
		p.cancel()
	}
}

// CancelPrefetch yields to an admitted capture handler without taking the
// analytical-capacity lock or waiting for speculative I/O.
func (r *Runtime) CancelPrefetch() { r.capacity.cancelPrefetch() }
