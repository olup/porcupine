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
}

var errGroupedFlushResults = errors.New("grouped flush writer returned an incorrect result count")

type groupedFlushCandidate struct {
	project string
	state   *bufferedProject
	oldest  time.Time
	bytes   int64
	alone   bool
}

func (b *Buffer) scheduleGrouped(now, cutoff time.Time, flushEvents int, wait *time.Duration) {
	config := *b.config.FlushGroup
	// A coalesced flush uses one slot. Other slots remain available to projects
	// approaching their buffer limits.
	slots := b.config.MaxFlushes - b.running + max(0, b.groupRunning-1)
	if slots == 0 {
		return
	}
	var candidates []groupedFlushCandidate
	for project, p := range b.projects {
		if p.running || len(p.ready) == 0 && len(p.pending) == 0 {
			continue
		}
		oldest, size, immediate := p.oldest, p.pendingBytes, b.thresholdReached(p, flushEvents)
		if len(p.ready) > 0 {
			batch := p.ready[0]
			oldest, size = batch.oldest, batch.bytes
			immediate = immediate || batch.recoverFirst || p.retryUpload
			// A deferred flush leaves admission open, and its sealed batches
			// still count toward the project's row and byte limits.
			if !immediate && !p.retryAt.IsZero() && !p.admissionBlocked {
				events, bytes := len(p.pending), p.pendingBytes
				for _, ready := range p.ready {
					events += len(ready.Events)
					bytes += ready.bytes
				}
				immediate = events >= flushEvents || bytes >= b.config.FlushBytes
			}
		}
		if now.Before(p.retryAt) {
			if b.draining || immediate {
				*wait = min(*wait, p.retryAt.Sub(now))
			}
			continue
		}
		// Each tick admits the projects already queued for one or more
		// bounded cycles. New arrivals and delayed retries wait for a tick.
		if !b.draining && !immediate && (oldest.After(cutoff) || p.retryAt.After(cutoff)) {
			continue
		}
		candidates = append(candidates, groupedFlushCandidate{project, p, oldest, size, immediate || size > config.MaxBytes})
	}
	slices.SortFunc(candidates, func(a, b groupedFlushCandidate) int {
		if order := a.oldest.Compare(b.oldest); order != 0 {
			return order
		}
		return strings.Compare(a.project, b.project)
	})
	var group []FlushBatch
	var groupBytes int64
	for _, c := range candidates {
		if b.ctx.Err() != nil {
			return
		}
		if c.alone {
			if slots == 0 || !b.makeReady(c.project, c.state, wait) {
				continue
			}
			batch := c.state.ready[0]
			if batch.recoverFirst || batch.bytes > config.MaxBytes {
				b.startSingle(c.state)
			} else {
				b.startGrouped([]FlushBatch{*batch}, false)
			}
			slots--
			continue
		}
		if b.groupRunning > 0 || len(group) == 0 && slots == 0 || len(group) == config.MaxProjects || c.bytes > config.MaxBytes-groupBytes {
			continue
		}
		if !b.makeReady(c.project, c.state, wait) {
			continue
		}
		if len(group) == 0 {
			slots--
		}
		batch := c.state.ready[0]
		group = append(group, *batch)
		groupBytes += batch.bytes
	}
	if len(group) > 0 && b.ctx.Err() == nil {
		slices.SortFunc(group, func(a, b FlushBatch) int { return strings.Compare(a.ProjectID, b.ProjectID) })
		b.startGrouped(group, true)
	}
}

func (b *Buffer) startGrouped(batches []FlushBatch, coalesced bool) {
	for _, batch := range batches {
		b.projects[batch.ProjectID].running = true
	}
	b.running += len(batches)
	if coalesced {
		b.groupRunning = len(batches)
	}
	go func() {
		config := b.config.FlushGroup
		started := time.Now()
		ctx, cancel := context.WithTimeout(b.ctx, config.MaxDuration)
		results := config.Writer(ctx, batches)
		cancel()
		elapsed := time.Since(started)
		for i, batch := range batches {
			err := errGroupedFlushResults
			if len(results) == len(batches) {
				err = results[i]
			}
			b.completed <- flushCompletion{project: batch.ProjectID, id: batch.ID, err: err, elapsed: elapsed, grouped: coalesced}
		}
	}()
}
