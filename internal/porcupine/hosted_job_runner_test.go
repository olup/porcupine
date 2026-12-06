package porcupine

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostedJobRenewalLossCancelsPreparation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	lost := errors.New("lease lost")
	var renewals atomic.Int64
	err := runWithHostedJobRenewal(ctx, time.Millisecond, func(context.Context) error {
		renewals.Add(1)
		return lost
	}, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, lost) || !errors.Is(err, context.Canceled) || renewals.Load() != 1 {
		t.Fatalf("renewals=%d error=%v", renewals.Load(), err)
	}
}

func TestHostedJobRenewalStopsAtCompletion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	renewing := make(chan struct{})
	var returned atomic.Bool
	err := runWithHostedJobRenewal(ctx, time.Millisecond, func(ctx context.Context) error {
		close(renewing)
		<-ctx.Done()
		returned.Store(true)
		// The atomic finish could remove the running lease while a
		// concurrently issued renew still awaits its database response.
		return errors.New("lease is no longer running")
	}, func(ctx context.Context) error {
		select {
		case <-renewing:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil || !returned.Load() {
		t.Fatalf("renewal returned=%v error=%v", returned.Load(), err)
	}
}
