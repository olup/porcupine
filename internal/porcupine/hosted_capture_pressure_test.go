package porcupine

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
)

func TestHostedCapturePressureTracksWaitersAndLiveBuffer(t *testing.T) {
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
		p := &hostedCapturePressure{buffer: buffer, waiters: make(chan struct{}, 2)}
		p.waiters <- struct{}{}
		if p.underPressure() {
			t.Fatal("an idle buffer with one transient guard waiter put queries under capture pressure")
		}
		p.waiters <- struct{}{}
		if !p.underPressure() {
			t.Fatal("guard contention was not visible immediately")
		}
		<-p.waiters
		<-p.waiters
		if p.underPressure() {
			t.Fatal("guard pressure lingered after the waiters left")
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
		if !p.underPressure() {
			t.Fatal("queued events and in-flight flush retained enough capacity to signal capture pressure")
		}
		close(complete)
		synctest.Wait()
		time.Sleep(hostedCaptureSampleInterval)
		if p.underPressure() {
			t.Fatal("capture pressure lingered after the live buffer drained")
		}
	})
}
