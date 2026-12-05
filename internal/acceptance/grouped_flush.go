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
	// AdaptiveCPUTime enables adaptive timer departures. It returns cumulative
	// process CPU time and the worker's CPU capacity (logical cores).
	AdaptiveCPUTime func() (time.Duration, int)
	// OnDeparture may wake background work once per group outside shutdown.
	// It must not block.
	OnDeparture func()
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
	minAdaptiveFlushInterval = 5 * time.Second
)

type groupedSchedule struct {
	cutoff, nextTick time.Time
	generation       uint64
	more             bool
	interval         time.Duration
	sampledAt        time.Time
	cpuTime          time.Duration
	cycleStarted     time.Time
	recentCycle      time.Duration
}

func (b *Buffer) resetGroupTimer(now time.Time, s *groupedSchedule) {
	s.interval = b.config.FlushInterval
	if sample := b.config.FlushGroup.AdaptiveCPUTime; sample != nil && s.interval > minAdaptiveFlushInterval {
		s.interval = minAdaptiveFlushInterval
		s.cpuTime, _ = sample()
		s.sampledAt = now
	}
	s.nextTick = now.Add(s.interval)
}

// A short departure commits more frequently only if both capture load and
// total process CPU usage leave headroom. A slow preceding train also keeps
// the longer cadence: do not run trains continuously just because CPU is idle
// while waiting on object storage.
func (b *Buffer) adaptiveGroupTimerDue(now time.Time, s *groupedSchedule) bool {
	if now.Before(s.nextTick) {
		return false
	}
	config := b.config.FlushGroup
	if config.AdaptiveCPUTime == nil || s.interval >= b.config.FlushInterval {
		return true
	}
	cpu, cores := config.AdaptiveCPUTime()
	wall := now.Sub(s.sampledAt)
	// Use current charged occupancy, not a train's completed output size. A
	// full interval of capture at this rate should produce reasonably sized
	// trains; do not turn sustained input into many small files.
	small := b.bytes < max(1, min(b.config.MaxBytes, config.MaxBytes)/20) &&
		b.events < max(1, b.config.MaxEvents/20)
	spareCPU := s.cpuTime > 0 && cpu >= s.cpuTime && cores > 0 &&
		wall > 0 && float64(cpu-s.cpuTime) < float64(wall)*float64(cores)*0.5
	if b.events == 0 || small && spareCPU && s.recentCycle < minAdaptiveFlushInterval {
		return true
	}
	// Extend this timer once, keeping its original phase. Pressure and
	// byte-tail departures can still happen before the extended tick.
	s.nextTick = s.nextTick.Add(b.config.FlushInterval - s.interval)
	s.interval = b.config.FlushInterval
	return !now.Before(s.nextTick)
}

func (b *Buffer) scheduleGrouped(now time.Time, s *groupedSchedule, wait *time.Duration) {
	config := *b.config.FlushGroup
	adaptive := config.AdaptiveCPUTime != nil && b.config.FlushInterval > minAdaptiveFlushInterval
	if adaptive && b.groupRunning == 0 && !s.cycleStarted.IsZero() {
		s.recentCycle = now.Sub(s.cycleStarted)
		s.cycleStarted = time.Time{}
	}
	// Each group uses one slot. Other slots remain available to oversized
	// requests and recovery that needs a standalone flush.
	slots := b.config.MaxFlushes - b.running + max(0, b.groupRunning-1)
	if slots <= 0 {
		return
	}
	canGroup := b.groupRunning == 0
	// Leave room for requests arriving while the next group is in flight.
	workerPressure := b.events >= b.config.MaxEvents-b.config.MaxEvents/10 ||
		b.bytes >= b.config.MaxBytes-b.config.MaxBytes/10
	var trigger string
	switch {
	case b.draining:
		trigger = groupDrain
	case canGroup && b.adaptiveGroupTimerDue(now, s):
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
	var seals []pendingSeal
	waitingForSlot := false
	departure := FlushDeparture{Trigger: trigger, Closure: "time", Interval: s.interval}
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
		var batch *FlushBatch
		if len(p.ready) > 0 {
			batch = p.ready[0]
		} else {
			seal := b.prepareSeal(c.project, p)
			seals = append(seals, seal)
			batch = seal.batch
		}
		if len(group) == 0 {
			slots--
		}
		group = append(group, *batch)
		departure.Bytes += batch.bytes
		departure.Events += len(batch.Events)
		if c.byteTail {
			departure.LeftBehind++
		}
	}
	if trigger == groupTimer && !waitingForSlot {
		if adaptive {
			if b.events == 0 {
				s.recentCycle = 0
			}
			b.resetGroupTimer(now, s)
		} else {
			// Keep the original phase after a pressure departure or a slow cycle.
			s.nextTick = s.nextTick.Add((now.Sub(s.nextTick)/s.interval + 1) * s.interval)
		}
	}
	if canGroup && !waitingForSlot {
		s.more = departure.LeftBehind > 0
	}
	if len(group) > 0 && b.ctx.Err() == nil {
		// A single durable commit seals the newly selected members before any
		// of them leave the pending queue or reach the grouped writer.
		if err := b.sealPending(seals); err != nil {
			for _, seal := range seals {
				p := b.projects[seal.batch.ProjectID]
				b.retryJournal(p, "seal")
				*wait = min(*wait, p.retryDelay)
			}
			return
		}
		if b.ctx.Err() != nil {
			return
		}
		if s.more {
			departure.Closure = groupBytes
		}
		if adaptive {
			s.cycleStarted = now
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
