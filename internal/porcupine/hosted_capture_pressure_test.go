package porcupine

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
)

func TestHostedCapturePressureTracksLiveBuffer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		config := acceptance.DefaultBufferConfig()
		config.MaxEvents, config.ProjectMaxEvents = 4, 4
		complete := make(chan struct{})
		buffer, err := acceptance.NewBuffer(ctx, config, func(ctx context.Context, _ acceptance.FlushBatch) error {
			select {
			case <-complete:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		p := &hostedCapturePressure{buffer: buffer}
		if got := p.retryAfter(); got != 0 {
			t.Fatalf("idle buffer reported %s of capture pressure", got)
		}
		batch := acceptance.Batch{ProjectID: "p", Events: []acceptance.Input{
			{Event: eventapi.Event{ProjectID: "p", Event: "view", UUID: "a"}},
			{Event: eventapi.Event{ProjectID: "p", Event: "view", UUID: "b"}},
			{Event: eventapi.Event{ProjectID: "p", Event: "view", UUID: "c"}},
		}}
		if _, err := buffer.Accept(ctx, batch, acceptance.Peer{}, false); err != nil {
			t.Fatal(err)
		}
		time.Sleep(hostedCaptureSampleInterval)
		if got := p.retryAfter(); got != hostedCaptureCooldown {
			t.Fatalf("live buffer backlog left %s of pressure, want %s", got, hostedCaptureCooldown)
		}
		close(complete)
		synctest.Wait()
		time.Sleep(hostedCaptureSampleInterval)
		remaining := hostedCaptureCooldown - hostedCaptureSampleInterval
		if got := p.retryAfter(); got != remaining {
			t.Fatalf("drained buffer cooldown remaining = %s, want %s", got, remaining)
		}
		time.Sleep(remaining)
		if got := p.retryAfter(); got != 0 {
			t.Fatalf("buffer pressure lingered past cooldown: %s", got)
		}
	})
}

func TestHostedCapturePressureReportsSharedBufferFullHTTP(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	_, firstKey := project(t, s)
	_, secondKey := project(t, s)
	s.deletionCancel()
	<-s.deletionDone
	s.stopUsage()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		config := testBufferConfig()
		config.ProjectMaxEvents = 1
		config.MaxProjects = 1
		buffer, err := acceptance.NewBuffer(ctx, config, func(ctx context.Context, _ acceptance.FlushBatch) error {
			<-ctx.Done()
			return ctx.Err()
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		pressure := &hostedCapturePressure{buffer: buffer, waiters: make(chan struct{}, 1)}
		s.hosted = &hostedRuntime{buffer: buffer, flusher: &hostedLiveFlusher{policy: hostedIngestionPolicy{db: s.control}}}
		s.acceptance = buffer
		s.capturePressure = pressure
		defer func() { s.hosted = nil }()

		const event = `{"type":"track","message_id":"pressure-check","name":"page","actor_id":"visitor"}`
		nativeRequest(t, s, firstKey, event, 200)
		if rejected := nativeRequest(t, s, firstKey, event, 503); rejected["error"] != "buffer is full" {
			t.Fatalf("unexpected project buffer rejection: %v", rejected)
		}
		nativeRequest(t, s, secondKey, "["+event+","+event+"]", 503)
		if got := pressure.retryAfter(); got != 0 {
			t.Fatalf("project-only refusals caused worker-wide pressure: %s", got)
		}
		if rejected := nativeRequest(t, s, secondKey, event, 503); rejected["error"] != "buffer is full" {
			t.Fatalf("unexpected capture rejection: %v", rejected)
		}
		if got := pressure.retryAfter(); got != hostedCaptureCooldown {
			t.Fatalf("buffer-full rejection left %s of capture pressure, want %s", got, hostedCaptureCooldown)
		}
		time.Sleep(hostedCaptureCooldown / 2)
		nativeRequest(t, s, secondKey, event, 503)
		time.Sleep(hostedCaptureCooldown / 2)
		if got := pressure.retryAfter(); got != hostedCaptureCooldown/2 {
			t.Fatalf("repeated buffer-full rejection extended pressure by %s, want %s", got, hostedCaptureCooldown/2)
		}
		time.Sleep(hostedCaptureCooldown / 2)
		if got := pressure.retryAfter(); got != 0 {
			t.Fatalf("buffer-full rejection pressure lingered past cooldown: %s", got)
		}
	})
}
