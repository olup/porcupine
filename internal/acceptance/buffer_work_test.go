package acceptance

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestBufferedAcceptanceBoundsFlushWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		configure func(*BufferConfig, Input)
		identity  bool
		sizes     []int
		want      []int
	}{
		{"rows", func(c *BufferConfig, _ Input) { c.FlushEvents = 4 }, false, []int{3, 2, 2}, []int{3, 4}},
		{"bytes", func(c *BufferConfig, input Input) { c.FlushBytes = 4 * bufferedInputBytes(input) }, false, []int{3, 2, 2}, []int{3, 4}},
		{"identity commands", func(c *BufferConfig, _ Input) { c.FlushIdentityCommands = 2 }, true, []int{1, 2, 1}, []int{1, 2, 1}},
		{"oversized request", func(c *BufferConfig, _ Input) { c.FlushEvents = 4 }, false, []int{5, 2, 2}, []int{5, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := Input{Event: event.Event{ProjectID: "p", UUID: "0", Event: "view", Properties: []byte(`{"a":1}`)}}
			if tc.identity {
				var err error
				input, err = ValidateInput(event.Event{ProjectID: "p", UUID: "0", Event: "$set", DistinctID: "person", Properties: []byte(`{"$set":{"plan":"a"}}`)})
				if err != nil {
					t.Fatal(err)
				}
			}
			config := testBufferConfig()
			tc.configure(&config, input)
			var sizes []int
			next := 0
			b := newTestBuffer(t, config, func(_ context.Context, batch FlushBatch) error {
				sizes = append(sizes, len(batch.Events))
				for _, item := range batch.Events {
					if got := item.Input.Event.UUID; got != strconv.Itoa(next) {
						t.Errorf("event %d has UUID %q", next, got)
					}
					next++
				}
				if !batch.Events[len(batch.Events)-1].requestEnd {
					t.Error("flush ended inside an accepted request")
				}
				return nil
			})
			uuid := 0
			for _, n := range tc.sizes {
				batch := Batch{ProjectID: "p", Events: make([]Input, n)}
				for i := range batch.Events {
					batch.Events[i] = input
					batch.Events[i].Event.UUID = strconv.Itoa(uuid)
					uuid++
				}
				if _, err := b.Accept(t.Context(), batch, Peer{}, false); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := b.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(sizes, tc.want) || next != uuid || b.Snapshot().Bytes != 0 {
				t.Fatalf("flush sizes %v, want %v, delivered %d of %d, snapshot %+v", sizes, tc.want, next, uuid, b.Snapshot())
			}
		})
	}
}

func TestBufferedAcceptanceTimeoutWaitsForProof(t *testing.T) {
	t.Parallel()
	for _, committed := range []bool{false, true} {
		t.Run(strconv.FormatBool(committed), func(t *testing.T) {
			t.Parallel()
			calls := make(chan FlushBatch, 8)
			failures := 0
			var parentID string
			config := testBufferConfig()
			config.RetryMin = time.Millisecond
			b := newTestBuffer(t, config, func(_ context.Context, batch FlushBatch) error {
				batch.Events = append([]BufferedEvent(nil), batch.Events...)
				calls <- batch
				if parentID == "" {
					parentID = batch.ID
				}
				if batch.ID != parentID {
					return nil
				}
				if !batch.RecoverBeforeSplit() {
					return errors.Join(ErrNativeFlushTimeout, context.DeadlineExceeded)
				}
				if failures == 0 {
					failures++
					return errors.New("proof query unavailable")
				}
				if committed {
					return nil
				}
				return ErrSplitLiveBatch
			})
			for i := range 3 {
				batch := testBufferBatch("p", i+1)
				for j := range batch.Events {
					batch.Events[j].Event.MessageID = strconv.Itoa(i)
				}
				if _, err := b.Accept(t.Context(), batch, Peer{}, false); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := b.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if len(calls) < 3 {
				t.Fatalf("expected the original attempt and two recovery attempts, got %d", len(calls))
			}
			initial, unavailable, recovered := <-calls, <-calls, <-calls
			if initial.RecoverBeforeSplit() || !unavailable.RecoverBeforeSplit() || !recovered.RecoverBeforeSplit() || initial.ID != unavailable.ID || initial.ID != recovered.ID || !reflect.DeepEqual(initial.Events, recovered.Events) {
				t.Fatal("proof lookup did not retain the original batch")
			}
			if committed {
				if len(calls) != 0 {
					t.Fatal("committed parent was split")
				}
				return
			}
			if len(calls) != 2 {
				t.Fatalf("expected two ordered child attempts, got %d", len(calls))
			}
			left, right := <-calls, <-calls
			if left.ID == initial.ID || right.ID == initial.ID || left.ID == right.ID || left.RecoverBeforeSplit() || right.RecoverBeforeSplit() ||
				!reflect.DeepEqual(left.Events, initial.Events[:3]) || !reflect.DeepEqual(right.Events, initial.Events[3:]) {
				t.Fatal("split did not retain inputs in request order under distinct child IDs")
			}
		})
	}
}
