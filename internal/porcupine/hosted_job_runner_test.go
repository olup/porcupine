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

// A long export fills the output pool while compact workers finish. An
// until-idle slot exits independently; it cannot take another kind's work.
func TestHostedJobSlotsDoNotBorrowCapacity(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	exportStarted := make(chan struct{}, 32)
	compactFinished := make(chan struct{}, 32)
	releaseExport := make(chan struct{})
	exportPoolFull := make(chan struct{})
	slots, err := planHostedJobSlots(nil, 3, 2)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- runHostedJobSlots(ctx, slots, func(ctx context.Context, kind hostedJobKind) error {
			switch kind {
			case hostedJobExport:
				exportStarted <- struct{}{}
				select {
				case <-releaseExport:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			case hostedJobCompact:
				select {
				case <-exportPoolFull:
					compactFinished <- struct{}{}
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			default:
				return errors.New("unexpected job kind")
			}
		})
	}()
	for range 2 {
		select {
		case <-exportStarted:
		case <-ctx.Done():
			t.Fatal("export workers did not fill output pool")
		}
	}
	close(exportPoolFull)
	for range 3 {
		select {
		case <-compactFinished:
		case <-ctx.Done():
			t.Fatal("compact worker was blocked behind export")
		}
	}
	select {
	case err := <-done:
		t.Fatalf("runner exited while exports were in flight: %v", err)
	default:
	}
	close(releaseExport)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("runner failed to stop after exports released")
	}
	if len(exportStarted) != 0 || len(compactFinished) != 0 {
		t.Fatal("a pool exceeded its configured capacity")
	}
}
