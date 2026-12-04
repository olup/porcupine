package porcupine

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
)

const (
	hostedCaptureSampleInterval = 250 * time.Millisecond
	hostedCaptureCooldown       = time.Second
)

type hostedCapturePressure struct {
	buffer        *acceptance.Buffer
	waiters       chan struct{}
	mu            sync.Mutex
	checked       time.Time
	backlog       atomic.Bool
	cooldownUntil atomic.Pointer[time.Time]
}

func (p *hostedCapturePressure) recordPressure() {
	until := time.Now().Add(hostedCaptureCooldown)
	for previous := p.cooldownUntil.Load(); previous == nil || until.After(*previous); previous = p.cooldownUntil.Load() {
		if p.cooldownUntil.CompareAndSwap(previous, &until) {
			return
		}
	}
}

func (p *hostedCapturePressure) retryAfter() time.Duration {
	if len(p.waiters) > 0 || p.bufferPressured() {
		p.recordPressure()
		return hostedCaptureCooldown
	}
	if until := p.cooldownUntil.Load(); until != nil {
		return max(0, time.Until(*until))
	}
	return 0
}

func (p *hostedCapturePressure) bufferPressured() bool {
	if p.mu.TryLock() {
		if time.Since(p.checked) >= hostedCaptureSampleInterval {
			p.checked = time.Now()
			if backlog, sampled := p.buffer.SampleCapturePressure(); sampled {
				p.backlog.Store(backlog)
			}
		}
		p.mu.Unlock()
	}
	return p.backlog.Load()
}
