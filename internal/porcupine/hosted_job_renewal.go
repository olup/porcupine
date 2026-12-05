package porcupine

import (
	"context"
	"errors"
	"time"
)

// A renewal failure cancels preparation immediately. The caller waits for
// actual return before acknowledging activity or recycling the job slot.
func runWithHostedJobRenewal(parent context.Context, interval time.Duration, renew func(context.Context) error, run func(context.Context) error) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				done <- nil
				return
			case <-ticker.C:
				if err := renew(ctx); err != nil {
					cancel()
					done <- err
					return
				}
			}
		}
	}()
	err := run(ctx)
	cancel()
	renewErr := <-done
	// Success may already be committed when a concurrent renewal finds its
	// lease gone. Never requeue a job known to have succeeded.
	if err == nil {
		return nil
	}
	return errors.Join(err, renewErr)
}
