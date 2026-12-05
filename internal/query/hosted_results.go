package query

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/lake"
)

var (
	errResultBypass = errors.New("hosted query result sharing disabled")
	errResultStale  = apierr.New(503, "query snapshot changed; retry the query")
	errResultFull   = apierr.New(429, "query result sharing capacity reached")
)

// The signature includes the complete read and effective authority. Snapshot
// keys identify local observations, not just a DuckLake snapshot number.
type resultKey struct {
	project   string
	snapshot  uint64
	signature [32]byte
}

const maxResultFlightWaiters = 32

type resultEntry struct {
	key    resultKey
	result lake.AnalyticsResult
	bytes  int64
}

type resultFlight struct {
	done        chan struct{}
	cancel      context.CancelFunc
	waiters     int
	invalidated bool
	result      lake.AnalyticsResult
	err         error
}

type hostedResultCache struct {
	mu                       sync.Mutex
	entries                  map[resultKey]*list.Element
	lru                      list.List
	bytes                    int64
	flights                  map[resultKey]*resultFlight
	waiters                  int
	maxEntries               int
	maxBytes, maxResultBytes int64
	maxKeys, maxWaiters      int
	metric                   func(string)
}

func newHostedResultCache(maxEntries int, maxBytes, maxResultBytes int64, maxKeys, maxWaiters int, metric func(string)) *hostedResultCache {
	return &hostedResultCache{
		entries: make(map[resultKey]*list.Element), flights: make(map[resultKey]*resultFlight),
		maxEntries: maxEntries, maxBytes: maxBytes, maxResultBytes: maxResultBytes,
		maxKeys: maxKeys, maxWaiters: maxWaiters, metric: metric,
	}
}

func (c *hostedResultCache) stats() (entries int, bytes int64, flights, waiters int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.bytes, len(c.flights), c.waiters
}

func (c *hostedResultCache) count(outcome string) {
	if c.metric != nil {
		c.metric(outcome)
	}
}

func (c *hostedResultCache) caches() bool {
	return c.maxEntries > 0 && c.maxBytes > 0 && c.maxResultBytes > 0
}

func (c *hostedResultCache) coalesces() bool {
	return c.maxKeys > 0 && c.maxWaiters > 0
}

// Do may perform a single independently canceled execution for several callers.
// current must be a local, nonblocking check for the pinned snapshot. It is
// checked before sharing and after execution, including on each return path.
func (c *hostedResultCache) Do(ctx context.Context, key resultKey, current func() bool, admit func() error, execute func(context.Context) (lake.AnalyticsResult, error)) (lake.AnalyticsResult, error) {
	if !c.caches() && !c.coalesces() {
		c.count("bypass")
		return lake.AnalyticsResult{}, errResultBypass
	}
	if err := ctx.Err(); err != nil {
		c.count("cancelled")
		return lake.AnalyticsResult{}, err
	}
	c.mu.Lock()
	if !current() {
		c.mu.Unlock()
		c.count("stale")
		return lake.AnalyticsResult{}, errResultStale
	}
	c.observe(key)
	element := c.entries[key]
	flight := c.flights[key]
	if c.waiters >= c.maxWaiters || (element == nil && c.coalesces() &&
		((flight == nil && len(c.flights) >= c.maxKeys) ||
			(flight != nil && (flight.waiters == 0 || flight.waiters >= maxResultFlightWaiters || flight.invalidated)))) {
		c.mu.Unlock()
		c.count("limited")
		return lake.AnalyticsResult{}, errResultFull
	}
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		c.count("cancelled")
		return lake.AnalyticsResult{}, err
	}
	if admit != nil {
		if err := admit(); err != nil {
			c.mu.Unlock()
			return lake.AnalyticsResult{}, err
		}
	}
	c.waiters++
	if element != nil {
		defer c.leave(nil)
		c.lru.MoveToFront(element)
		result := element.Value.(*resultEntry).result
		c.mu.Unlock()
		c.count("hit")
		return c.deliver(ctx, current, result, nil)
	}
	if !c.coalesces() {
		defer c.leave(nil)
		c.mu.Unlock()
		c.count("miss")
		result, err := execute(ctx)
		if err == nil && ctx.Err() == nil {
			if bytes := c.cacheSize(key, result); bytes > 0 {
				owned := cloneAnalyticsResult(result)
				c.mu.Lock()
				if current() && ctx.Err() == nil {
					c.insert(key, owned, bytes)
				}
				c.mu.Unlock()
			}
		}
		return c.deliver(ctx, current, result, err)
	}
	if flight == nil {
		shared, cancel := context.WithCancel(context.WithoutCancel(ctx))
		flight = &resultFlight{done: make(chan struct{}), cancel: cancel, waiters: 1}
		c.flights[key] = flight
		c.mu.Unlock()
		c.count("miss")
		go c.execute(shared, key, current, flight, execute)
	} else {
		flight.waiters++
		c.mu.Unlock()
		c.count("coalesced")
	}
	defer c.leave(flight)
	select {
	case <-ctx.Done():
		c.count("cancelled")
		return lake.AnalyticsResult{}, ctx.Err()
	case <-flight.done:
		return c.deliver(ctx, current, flight.result, flight.err)
	}
}

func (c *hostedResultCache) deliver(ctx context.Context, current func() bool, result lake.AnalyticsResult, err error) (lake.AnalyticsResult, error) {
	if stopped := ctx.Err(); stopped != nil {
		c.count("cancelled")
		return lake.AnalyticsResult{}, stopped
	}
	if err != nil {
		return lake.AnalyticsResult{}, err
	}
	result = cloneAnalyticsResult(result)
	if !current() {
		c.count("stale")
		return lake.AnalyticsResult{}, errResultStale
	}
	if stopped := ctx.Err(); stopped != nil {
		c.count("cancelled")
		return lake.AnalyticsResult{}, stopped
	}
	return result, nil
}

func (c *hostedResultCache) execute(ctx context.Context, key resultKey, current func() bool, flight *resultFlight, execute func(context.Context) (lake.AnalyticsResult, error)) {
	result, err := execute(ctx)
	var bytes int64
	if err == nil {
		result = cloneAnalyticsResult(result)
		bytes = c.cacheSize(key, result)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer flight.cancel()
	if err == nil {
		switch {
		case flight.invalidated || !current():
			err = errResultStale
			c.count("stale")
		case flight.waiters == 0:
			err = context.Canceled
		default:
			if bytes > 0 {
				c.insert(key, result, bytes)
			}
		}
	}
	if err == nil {
		flight.result = result
	}
	flight.err = err
	delete(c.flights, key)
	close(flight.done)
}

func (c *hostedResultCache) leave(flight *resultFlight) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waiters--
	if flight == nil {
		return
	}
	flight.waiters--
	if flight.waiters == 0 {
		// Keep the key reserved until execution returns, even if native
		// cancellation is unresponsive. Nothing can join an abandoned flight.
		flight.cancel()
	}
}

// observe drops old project entries and prevents an older in-flight result
// from reappearing after a new current snapshot is observed. It needs no
// unbounded per-project generation table.
func (c *hostedResultCache) observe(key resultKey) {
	for old, element := range c.entries {
		if old.project == key.project && old.snapshot != key.snapshot {
			c.evict(element)
		}
	}
	for old, flight := range c.flights {
		if old.project == key.project && old.snapshot != key.snapshot {
			flight.invalidated = true
		}
	}
}

func (c *hostedResultCache) cacheSize(key resultKey, result lake.AnalyticsResult) int64 {
	if !c.caches() {
		return 0
	}
	bytes := analyticsResultSize(key, result)
	if bytes > c.maxResultBytes || bytes > c.maxBytes {
		c.count("oversized")
		return 0
	}
	return bytes
}

// insert takes ownership of a result that will never be exposed to callers.
func (c *hostedResultCache) insert(key resultKey, result lake.AnalyticsResult, bytes int64) {
	if existing := c.entries[key]; existing != nil {
		c.evict(existing)
	}
	for len(c.entries) >= c.maxEntries || c.bytes > c.maxBytes-bytes {
		c.evict(c.lru.Back())
	}
	entry := &resultEntry{key: key, result: result, bytes: bytes}
	c.entries[key] = c.lru.PushFront(entry)
	c.bytes += bytes
}

func (c *hostedResultCache) evict(element *list.Element) {
	entry := element.Value.(*resultEntry)
	delete(c.entries, entry.key)
	c.lru.Remove(element)
	c.bytes -= entry.bytes
	c.count("evicted")
}

// Charge backing storage as well as value payloads. Per-row and per-cell
// overhead is deliberately conservative for Go maps, slices and pointers.
func analyticsResultSize(key resultKey, result lake.AnalyticsResult) int64 {
	bytes := 256 + int64(len(key.project))
	for _, column := range result.Meta {
		bytes += 64 + int64(len(column.Name)) + int64(len(column.Type))
	}
	for _, row := range result.Data {
		bytes += 128
		for name, value := range row {
			bytes += 128 + int64(len(name)) + int64(len(value))
		}
	}
	return bytes
}

func cloneAnalyticsResult(result lake.AnalyticsResult) lake.AnalyticsResult {
	if result.Meta != nil {
		meta := make([]lake.AnalyticsResultColumn, len(result.Meta))
		for i, column := range result.Meta {
			meta[i] = lake.AnalyticsResultColumn{Name: strings.Clone(column.Name), Type: strings.Clone(column.Type)}
		}
		result.Meta = meta
	}
	if result.Data != nil {
		data := make([]map[string]json.RawMessage, len(result.Data))
		for i, row := range result.Data {
			if row == nil {
				continue
			}
			copyRow := make(map[string]json.RawMessage, len(row))
			for name, value := range row {
				var copyValue json.RawMessage
				if value != nil {
					copyValue = make(json.RawMessage, len(value))
					copy(copyValue, value)
				}
				copyRow[strings.Clone(name)] = copyValue
			}
			data[i] = copyRow
		}
		result.Data = data
	}
	return result
}
