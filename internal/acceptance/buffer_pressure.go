package acceptance

import "time"

// SampleCapturePressure reports whether the worker's live buffer is close to
// refusing capture or has a substantial backlog past its normal flush window.
// A caller can retry an unavailable sample without waiting behind a durable
// journal transaction.
func (b *Buffer) SampleCapturePressure() (pressured, sampled bool) {
	if !b.mu.TryLock() {
		return false, false
	}
	defer b.mu.Unlock()
	if b.events >= b.config.MaxEvents-b.config.MaxEvents/4 || b.bytes >= b.config.MaxBytes-b.config.MaxBytes/4 {
		return true, true
	}
	if b.events < (b.config.MaxEvents-1)/4+1 && b.bytes < (b.config.MaxBytes-1)/4+1 {
		return false, true
	}
	lag := 2 * b.config.FlushInterval
	if group := b.config.FlushGroup; group != nil {
		lag = max(lag, b.config.FlushInterval+group.MaxDuration)
	}
	return b.hasLaggingProjects(b.config.Clock().Add(-lag)), true
}

func (b *Buffer) hasLaggingProjects(cutoff time.Time) bool {
	lagging := 0
	for _, p := range b.projects {
		if p.quarantine != "" {
			continue
		}
		if !p.oldest.IsZero() && p.oldest.Before(cutoff) || len(p.ready) > 0 && p.ready[0].oldest.Before(cutoff) {
			lagging++
			if lagging >= 2 {
				return true
			}
		}
	}
	return false
}
