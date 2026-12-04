package acceptance

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

// FlushGroupFunc follows the FlushFunc contract for each batch. The projects are
// distinct and ordered by ID. Return one result per input in that order.
type FlushGroupFunc func(context.Context, []FlushBatch) []error

type FlushGroupConfig struct {
	Writer      FlushGroupFunc
	MaxProjects int
	MaxBytes    int64
	MaxDuration time.Duration
	// BorrowProjectCapacity allows projects to double their limits while the
	// resulting worker occupancy stays within half of both worker limits.
	BorrowProjectCapacity bool
}

var errGroupedFlushResults = errors.New("grouped flush writer returned an incorrect result count")

type groupedFlushCandidate struct {
	project string
	state   *bufferedProject
	oldest  time.Time
	urgent  bool
}

func (b *Buffer) scheduleGrouped(now, cutoff time.Time, flushEvents int, wait *time.Duration) (earlyDeparture bool) {
	config := *b.config.FlushGroup
	// Each group uses one slot. Other slots remain available to oversized
	// requests and recovery that needs a standalone flush.
	slots := b.config.MaxFlushes - b.running + max(0, b.groupRunning-1)
	if slots == 0 {
		return false
	}
	canGroup := b.groupRunning == 0
	pressure := canGroup && !b.draining && now.After(cutoff) && b.groupPressure(now, flushEvents)
	if pressure {
		cutoff = now
	}
	var candidates []groupedFlushCandidate
	for project, p := range b.projects {
		if p.running || len(p.ready) == 0 && len(p.pending) == 0 {
			continue
		}
		oldest, recoverFirst := p.oldest, false
		if len(p.ready) > 0 {
			oldest, recoverFirst = p.ready[0].oldest, p.ready[0].recoverFirst
		}
		urgent := recoverFirst || b.groupProjectPressure(p, flushEvents)
		if now.Before(p.retryAt) {
			if b.draining || urgent {
				*wait = min(*wait, p.retryAt.Sub(now))
			}
			continue
		}
		// Carry over projects that did not fit. A project that already boarded
		// waits for another trigger before sending its remaining work.
		if !b.draining && !urgent && (oldest.After(cutoff) || p.retryAt.After(cutoff) || p.boardedAt.Equal(cutoff)) {
			continue
		}
		if !canGroup && !recoverFirst && p.pendingBytes <= config.MaxBytes && (len(p.ready) == 0 || p.ready[0].bytes <= config.MaxBytes) {
			continue
		}
		candidates = append(candidates, groupedFlushCandidate{project, p, oldest, urgent})
	}
	slices.SortFunc(candidates, func(a, b groupedFlushCandidate) int {
		if order := a.oldest.Compare(b.oldest); order != 0 {
			return order
		}
		return strings.Compare(a.project, b.project)
	})
	if len(candidates) > 1 {
		// Give the oldest queued project first choice of space in every
		// departure. Fill remaining space with pressure projects first.
		slices.SortStableFunc(candidates[1:], func(a, b groupedFlushCandidate) int {
			switch {
			case a.urgent == b.urgent:
				return 0
			case a.urgent:
				return -1
			default:
				return 1
			}
		})
	}
	var group []FlushBatch
	var groupBytes int64
	for _, c := range candidates {
		if b.ctx.Err() != nil {
			return false
		}
		p := c.state
		bytes, recoverFirst := p.pendingBytes, false
		if len(p.ready) > 0 {
			bytes, recoverFirst = p.ready[0].bytes, p.ready[0].recoverFirst
		} else if bytes > config.MaxBytes-groupBytes {
			// A long queue can still have a bounded first batch.
			work, _ := b.pendingFlushWork(p)
			bytes = work.bytes
		}
		if recoverFirst || bytes > config.MaxBytes {
			if slots == 0 || !b.makeReady(c.project, p, wait) {
				continue
			}
			b.startSingle(p)
			slots--
			continue
		}
		if !canGroup || len(group) == 0 && slots == 0 || len(group) == config.MaxProjects || bytes > config.MaxBytes-groupBytes {
			continue
		}
		if !b.makeReady(c.project, p, wait) {
			continue
		}
		if len(group) == 0 {
			slots--
		}
		batch := p.ready[0]
		group = append(group, *batch)
		groupBytes += batch.bytes
	}
	if len(group) > 0 && b.ctx.Err() == nil {
		slices.SortFunc(group, func(a, b FlushBatch) int { return strings.Compare(a.ProjectID, b.ProjectID) })
		b.startGrouped(group, cutoff)
		return pressure
	}
	return false
}

func (b *Buffer) groupPressure(now time.Time, flushEvents int) bool {
	if b.events >= b.config.MaxEvents-b.config.MaxEvents/4 || b.bytes >= b.config.MaxBytes-b.config.MaxBytes/4 {
		return true
	}
	for _, p := range b.projects {
		if !p.running && !now.Before(p.retryAt) && b.groupProjectPressure(p, flushEvents) {
			return true
		}
	}
	return false
}

func (b *Buffer) groupProjectPressure(p *bufferedProject, flushEvents int) bool {
	if b.thresholdReached(p, flushEvents) {
		return true
	}
	if p.retryAt.IsZero() || p.admissionBlocked {
		return false
	}
	// A deferred flush keeps admission open while its sealed work remains
	// charged to the queue. Use both pending and sealed work for pressure.
	events, bytes := len(p.pending), p.pendingBytes
	for _, batch := range p.ready {
		events += len(batch.Events)
		bytes += batch.bytes
	}
	return events >= flushEvents || bytes >= b.config.FlushBytes
}

func (b *Buffer) startGrouped(batches []FlushBatch, cutoff time.Time) {
	for _, batch := range batches {
		p := b.projects[batch.ProjectID]
		p.running = true
		p.boardedAt = cutoff
	}
	b.running += len(batches)
	b.groupRunning = len(batches)
	ctx := b.traceFlushBoarding(b.ctx, batches)
	go func() {
		config := b.config.FlushGroup
		started := time.Now()
		ctx, cancel := context.WithTimeout(ctx, config.MaxDuration)
		results := config.Writer(ctx, batches)
		cancel()
		elapsed := time.Since(started)
		for i, batch := range batches {
			err := errGroupedFlushResults
			if len(results) == len(batches) {
				err = results[i]
			}
			b.completed <- flushCompletion{project: batch.ProjectID, id: batch.ID, err: err, elapsed: elapsed, grouped: true}
		}
	}()
}
