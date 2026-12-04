package porcupine

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
)

const hostedCaptureSampleInterval = 250 * time.Millisecond

type hostedCapturePressure struct {
	buffer  *acceptance.Buffer
	waiters chan struct{}
	mu      sync.Mutex
	checked time.Time
	backlog atomic.Bool
}

func (p *hostedCapturePressure) underPressure() bool {
	// A single request can briefly enter the guard queue as a slot frees.
	if len(p.waiters) >= 2 {
		return true
	}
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
