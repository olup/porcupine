package acceptance

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

// FlushGroupFunc follows the FlushFunc contract for each batch. The projects are
// distinct and ordered by ID. Return one result per input in that order.
type FlushGroupFunc func(context.Context, []FlushBatch) []error

type FlushGroupConfig struct {
	Writer      FlushGroupFunc
	MaxBytes    int64
	MaxDuration time.Duration
	// AdaptiveCadence uses recent cycle duration to schedule timer departures.
	AdaptiveCadence bool
	// OnDeparture may wake background work once per group outside shutdown.
	// It must not block.
	OnDeparture func()
	// OnCycleComplete runs after the last group in an adaptive cycle returns.
	// It must not block.
	OnCycleComplete func()
	// BorrowProjectCapacity allows projects to double their limits while the
	// resulting worker occupancy stays within half of both worker limits.
	BorrowProjectCapacity bool
}

var errGroupedFlushResults = errors.New("grouped flush writer returned an incorrect result count")

type groupedFlushCandidate struct {
	project  string
	state    *bufferedProject
	oldest   time.Time
	bytes    int64
	urgent   bool
	alone    bool
	byteTail bool
}

const (
	groupTimer               = "timer"
	groupPressure            = "pressure"
	groupBytes               = "bytes"
	groupDrain               = "drain"
	minAdaptiveFlushInterval = 8 * time.Second
)

type groupedSchedule struct {
	cutoff, nextTick      time.Time
	generation            uint64
	more                  bool
	interval, recentCycle time.Duration
	cycleStarted          time.Time
}

func (s *groupedSchedule) finishCycle(now time.Time, maxInterval time.Duration) {
	cycle := now.Sub(s.cycleStarted)
	s.cycleStarted = time.Time{}
	// Make room immediately for a slower cycle. Shorten more gradually so a
	// single fast cycle does not erase the headroom.
	s.recentCycle = max(cycle, s.recentCycle+(cycle-s.recentCycle)/4)
	s.interval = min(maxInterval, max(minAdaptiveFlushInterval, s.recentCycle+s.recentCycle*3/5))
	s.nextTick = now.Add(s.interval - cycle)
}

func (b *Buffer) scheduleGrouped(now time.Time, s *groupedSchedule, wait *time.Duration) {
	config := *b.config.FlushGroup
	// Each group uses one slot. Other slots remain available to oversized
	// requests and recovery that needs a standalone flush.
	slots := b.config.MaxFlushes - b.running + max(0, b.groupRunning-1)
	if slots <= 0 {
		return
	}
	canGroup := b.groupRunning == 0
	interval := s.interval
	// Leave room for requests arriving while the next group is in flight.
	workerPressure := b.events >= b.config.MaxEvents-b.config.MaxEvents/10 ||
		b.bytes >= b.config.MaxBytes-b.config.MaxBytes/10
	var trigger string
	switch {
	case b.draining:
		trigger = groupDrain
	case canGroup && !now.Before(s.nextTick):
		trigger = groupTimer
	case canGroup && s.more:
		trigger = groupBytes
	case canGroup && (workerPressure || b.groupHasProjectPressure(now)):
		trigger = groupPressure
	}
	if trigger == groupTimer || trigger == groupPressure {
		s.generation++
		s.cutoff = now
	}

	var candidates []groupedFlushCandidate
	for project, p := range b.projects {
		if p.running || len(p.ready) == 0 && len(p.pending) == 0 {
			continue
		}
		oldest, bytes, recoverFirst, byteTail := p.oldest, p.pendingBytes, false, false
		if len(p.ready) > 0 {
			batch := p.ready[0]
			oldest, bytes, recoverFirst = batch.oldest, batch.bytes, batch.recoverFirst
		} else if bytes > config.MaxBytes {
			// A long queue can still have a bounded first batch.
			work, _ := b.pendingFlushWork(p)
			bytes, byteTail = work.bytes, work.bytes < p.pendingBytes
		}
		alone := recoverFirst || bytes > config.MaxBytes
		urgent := b.groupProjectPressure(p)
		if now.Before(p.retryAt) {
			if b.draining || alone || urgent || workerPressure {
				*wait = min(*wait, p.retryAt.Sub(now))
			}
			continue
		}
		if !alone {
			if trigger == "" || !canGroup {
				continue
			}
			if trigger == groupBytes && (oldest.After(s.cutoff) || p.retryAt.After(s.cutoff) ||
				p.boardedGroup == s.generation && len(p.ready) > 0) {
				continue
			}
		}
		candidates = append(candidates, groupedFlushCandidate{project, p, oldest, bytes, urgent, alone, byteTail})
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
	waitingForSlot := false
	departure := FlushDeparture{Trigger: trigger, Closure: "time", Interval: interval}
	for _, c := range candidates {
		if b.ctx.Err() != nil {
			return
		}
		p := c.state
		if c.alone {
			if slots == 0 || !b.makeReady(c.project, p, wait) {
				continue
			}
			b.startSingle(p)
			slots--
			continue
		}
		if len(group) == 0 && slots == 0 {
			waitingForSlot = true
			continue
		}
		if c.bytes > config.MaxBytes-departure.Bytes {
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
		if c.byteTail {
			departure.LeftBehind++
		}
	}
	if trigger == groupTimer && !waitingForSlot {
		if config.AdaptiveCadence && b.events == 0 {
			// An empty tick returns the scheduler to its shortest interval.
			s.recentCycle = 0
			s.interval = min(b.config.FlushInterval, minAdaptiveFlushInterval)
			s.nextTick = now.Add(s.interval)
		} else {
			// Preserve the timer phase; adaptive departures set a new phase on completion.
			s.nextTick = s.nextTick.Add((now.Sub(s.nextTick)/interval + 1) * interval)
		}
	}
	if canGroup && !waitingForSlot {
		s.more = departure.LeftBehind > 0
	}
	if len(group) > 0 && b.ctx.Err() == nil {
		if config.AdaptiveCadence && trigger != groupDrain {
			s.cycleStarted = now
		}
		if s.more {
			departure.Closure = groupBytes
		}
		slices.SortFunc(group, func(a, b FlushBatch) int { return strings.Compare(a.ProjectID, b.ProjectID) })
		b.startGrouped(group, s.generation, departure)
	}
}

func (b *Buffer) groupHasProjectPressure(now time.Time) bool {
	for _, p := range b.projects {
		if !p.running && !now.Before(p.retryAt) && b.groupProjectPressure(p) {
			return true
		}
	}
	return false
}

func (b *Buffer) groupProjectPressure(p *bufferedProject) bool {
	if p.admissionBlocked {
		return false
	}
	events, bytes := len(p.pending), p.pendingBytes
	for _, batch := range p.ready {
		events += len(batch.Events)
		bytes += batch.bytes
	}
	return events >= b.config.ProjectMaxEvents-b.config.ProjectMaxEvents/4 ||
		bytes >= b.config.ProjectMaxBytes-b.config.ProjectMaxBytes/4
}

func (b *Buffer) startGrouped(batches []FlushBatch, generation uint64, departure FlushDeparture) {
	for _, batch := range batches {
		p := b.projects[batch.ProjectID]
		p.running = true
		p.boardedGroup = generation
	}
	b.running += len(batches)
	b.groupRunning = len(batches)
	if m := b.config.Metrics; m != nil {
		m.Add("porcupine_flush_train_departures_total", 1,
			observability.Label{Name: "trigger", Value: departure.Trigger},
			observability.Label{Name: "closure", Value: departure.Closure})
	}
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
