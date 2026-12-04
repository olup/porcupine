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
	// Adaptive varies the timer up to BufferConfig.FlushInterval.
	Adaptive bool
	// OnDeparture may wake background work once per group outside shutdown.
	// It must not block.
	OnDeparture func()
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

const (
	groupTimer    = "timer"
	groupPressure = "pressure"
	groupRetry    = "retry"
	groupDrain    = "drain"

	groupMinAdaptiveInterval = 10 * time.Second
)

type groupedSchedule struct {
	cutoff, nextTick, departedAt time.Time
	generation                   uint64
	trigger, activeTrigger       string
	interval                     time.Duration
	cycle                        time.Duration
	pressureShare                float64
}

func newGroupedSchedule(now time.Time, config BufferConfig) groupedSchedule {
	interval := config.FlushInterval
	if config.FlushGroup.Adaptive {
		interval = min(interval, groupMinAdaptiveInterval)
	}
	return groupedSchedule{nextTick: now.Add(interval), interval: interval}
}

func (s *groupedSchedule) open(now time.Time, trigger string) {
	s.generation++
	s.cutoff, s.trigger = now, trigger
	s.nextTick = now.Add(s.interval)
}

func (s *groupedSchedule) observe(config BufferConfig, elapsed time.Duration) {
	if !config.FlushGroup.Adaptive || s.activeTrigger == groupDrain || s.activeTrigger == groupRetry {
		return
	}
	// Smooth cycle duration and pressure share across departures.
	if s.cycle == 0 {
		s.cycle = elapsed
	} else {
		s.cycle += (elapsed - s.cycle) / 4
	}
	s.pressureShare *= 0.75
	if s.activeTrigger == groupPressure {
		s.pressureShare += 0.25
	}
	previous := s.interval
	step := 5 * time.Second
	switch {
	case s.pressureShare >= 0.5 || s.cycle < time.Second:
		s.interval = max(min(groupMinAdaptiveInterval, config.FlushInterval), s.interval-step)
	case s.cycle > 2*time.Second:
		s.interval = min(config.FlushInterval, s.interval+step)
	}
	if s.interval != previous {
		s.nextTick = s.departedAt.Add(s.interval)
	}
}

func (b *Buffer) scheduleGrouped(now time.Time, s *groupedSchedule, flushEvents int, wait *time.Duration) {
	config := *b.config.FlushGroup
	// Each group uses one slot. Other slots remain available to oversized
	// requests and recovery that needs a standalone flush.
	slots := b.config.MaxFlushes - b.running + max(0, b.groupRunning-1)
	if slots <= 0 {
		return
	}
	canGroup := b.groupRunning == 0
	// A timer opens a set of eligible work. If a bound divides that work,
	// subsequent groups may leave without waiting for another timer.
	trigger := s.trigger
	openNow := false
	switch {
	case b.draining:
		trigger = groupDrain
	case canGroup && !now.Before(s.nextTick):
		s.open(now, groupTimer)
		trigger = groupTimer
	case canGroup:
		if signal := b.groupSignal(now, flushEvents); signal != "" {
			trigger, openNow = signal, true
		}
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
		urgent := recoverFirst || b.groupProjectPressure(p, flushEvents) || p.retryUpload
		if now.Before(p.retryAt) {
			if b.draining || urgent {
				*wait = min(*wait, p.retryAt.Sub(now))
			}
			continue
		}
		// Carry over projects that did not fit. A project that already boarded
		// waits for another trigger before sending its remaining work.
		if !b.draining && !openNow && !urgent &&
			(oldest.After(s.cutoff) || p.retryAt.After(s.cutoff) || p.boardedGroup == s.generation) {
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
	departure := FlushDeparture{Trigger: trigger, Closure: "time", Interval: s.interval}
	for _, c := range candidates {
		if b.ctx.Err() != nil {
			return
		}
		p := c.state
		bytes, recoverFirst := p.pendingBytes, false
		if len(p.ready) > 0 {
			bytes, recoverFirst = p.ready[0].bytes, p.ready[0].recoverFirst
		} else if bytes > config.MaxBytes-departure.Bytes {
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
		if !canGroup || len(group) == 0 && slots == 0 {
			continue
		}
		if len(group) == config.MaxProjects || bytes > config.MaxBytes-departure.Bytes {
			if departure.LeftBehind == 0 {
				departure.Closure = "bytes"
				if len(group) == config.MaxProjects {
					departure.Closure = "project_count"
				}
			}
			departure.LeftBehind++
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
		departure.Bytes += batch.bytes
		departure.Events += len(batch.Events)
	}
	if len(group) > 0 && b.ctx.Err() == nil {
		if departure.LeftBehind == 0 {
			switch {
			case len(group) == config.MaxProjects:
				departure.Closure = "project_count"
			case departure.Bytes == config.MaxBytes:
				departure.Closure = "bytes"
			}
		}
		if openNow {
			s.open(now, trigger)
		}
		slices.SortFunc(group, func(a, b FlushBatch) int { return strings.Compare(a.ProjectID, b.ProjectID) })
		s.departedAt, s.activeTrigger = now, trigger
		b.startGrouped(group, s.generation, departure)
	}
}

func (b *Buffer) groupSignal(now time.Time, flushEvents int) string {
	if b.events >= b.config.MaxEvents-b.config.MaxEvents/4 || b.bytes >= b.config.MaxBytes-b.config.MaxBytes/4 {
		return groupPressure
	}
	var trigger string
	for _, p := range b.projects {
		if p.running || now.Before(p.retryAt) {
			continue
		}
		if b.groupProjectPressure(p, flushEvents) {
			return groupPressure
		}
		if p.retryUpload {
			trigger = groupRetry
		}
	}
	return trigger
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

func (b *Buffer) startGrouped(batches []FlushBatch, generation uint64, departure FlushDeparture) {
	for _, batch := range batches {
		p := b.projects[batch.ProjectID]
		p.running = true
		p.boardedGroup = generation
	}
	b.running += len(batches)
	b.groupRunning = len(batches)
	ctx := b.traceFlushBoarding(b.ctx, batches, &departure)
	if notify := b.config.FlushGroup.OnDeparture; notify != nil && departure.Trigger != groupDrain {
		notify()
	}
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
