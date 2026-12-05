package main

import (
	"context"
	"runtime/debug"
	"time"
)

func limitJobMemory(ctx context.Context, memoryMB int) {
	limit := int64(memoryMB) << 20
	debug.SetMemoryLimit(min(debug.SetMemoryLimit(-1), limit/3))
	// Go and DuckDB limits are separate; RSS also covers native allocations
	// outside both allocators. Terminate rather than risk the capture process.
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if residentBytes() > limit {
					exitJobMemoryLimit()
				}
			}
		}
	}()
}
