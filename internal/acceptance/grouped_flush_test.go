package acceptance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

func TestGroupedFlushBoundsAndOrder(t *testing.T) {
	t.Parallel()
	for _, draining := range []bool{false, true} {
		t.Run(fmt.Sprintf("draining=%v", draining), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := testBufferConfig()
				c.MaxFlushes = 1
				c.TraceFlushes = true
				var calls [][]string
				var departures []FlushDeparture
				var notifications int
				c.FlushGroup = &FlushGroupConfig{
					MaxBytes:    2*bufferedInputBytes(testBufferBatch("a", 1).Events[0]) + 64,
					MaxDuration: time.Second,
					OnDeparture: func() { notifications++ },
					Writer: func(ctx context.Context, batches []FlushBatch) []error {
						departures = append(departures, *LiveFlushBoarding(ctx).Departure)
						deadline, ok := ctx.Deadline()
						if !ok || time.Until(deadline) != time.Second {
							t.Error("group did not receive its configured deadline")
						}
						var projects []string
						for _, batch := range batches {
							projects = append(projects, batch.ProjectID)
						}
						calls = append(calls, projects)
						return make([]error, len(batches))
					},
				}
				b := newTestBuffer(t, c, unexpectedSingleFlush(t))
				synctest.Wait()
				start := time.Now()
				charges := make(map[string]int64)
				for _, project := range []string{"z", "b", "c", "a", "y"} {
					batch := testBufferBatch(project, 1)
					charges[project] = bufferedInputBytes(batch.Events[0])
					if _, err := b.Accept(t.Context(), batch, Peer{}, false); err != nil {
						t.Fatal(err)
					}
					time.Sleep(time.Nanosecond)
				}
				if !draining {
					time.Sleep(time.Until(start.Add(c.FlushInterval)))
					synctest.Wait()
				}
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
				want := [][]string{{"b", "z"}, {"a", "c"}, {"y"}}
				if !slices.EqualFunc(calls, want, slices.Equal[[]string]) {
					t.Fatalf("group calls %v, want %v", calls, want)
				}
				wantNotifications := 3
				if draining {
					wantNotifications = 0
				}
				if notifications != wantNotifications || len(departures) != len(want) {
					t.Fatalf("got %d maintenance notifications and %d traces for %d departures", notifications, len(departures), len(want))
				}
				for i, projects := range want {
					count := len(projects)
					var bytes int64
					for _, project := range projects {
						bytes += charges[project]
					}
					trigger, closure := groupBytes, groupBytes
					if draining {
						trigger = groupDrain
					} else if i == 0 {
						trigger = groupTimer
					}
					if i == 2 {
						closure = "time"
					}
					want := FlushDeparture{Trigger: trigger, Closure: closure, Interval: c.FlushInterval,
						Events: count, Bytes: bytes, LeftBehind: 5 - i*2 - count}
					if departures[i] != want {
						t.Fatalf("departure %d got %+v, want %+v", i, departures[i], want)
					}
				}
			})
		})
	}
}

func TestGroupedFlushThresholdsBoardWaitingProjects(t *testing.T) {
	t.Parallel()
	for _, limit := range []string{"events", "bytes"} {
		t.Run(limit, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				type call struct {
					batches []FlushBatch
					finish  chan struct{}
					trigger string
				}
				calls := make(chan call, 3)
				c := testBufferConfig()
				c.TraceFlushes = true
				var notifications int
				c.MaxFlushes = 2
				c.FlushInterval = time.Minute
				if limit == "events" {
					c.ProjectMaxEvents = 2
				} else {
					c.ProjectMaxBytes = 2*bufferedInputBytes(testBufferBatch("c", 1).Events[0]) + 64
					c.FlushBytes = c.ProjectMaxBytes
				}
				c.FlushGroup = &FlushGroupConfig{
					MaxBytes: c.MaxBytes, MaxDuration: time.Second,
					OnDeparture: func() { notifications++ },
					Writer: func(ctx context.Context, batches []FlushBatch) []error {
						finish := make(chan struct{})
						calls <- call{batches, finish, LiveFlushBoarding(ctx).Departure.Trigger}
						results := make([]error, len(batches))
						select {
						case <-finish:
						case <-ctx.Done():
							for i := range results {
								results[i] = ctx.Err()
							}
						}
						return results
					},
				}
				b := newTestBuffer(t, c, unexpectedSingleFlush(t))
				acceptGroupedTestBatch(t, b, "a", 1)
				time.Sleep(c.FlushInterval / 2)
				acceptGroupedTestBatch(t, b, "b", 1)
				synctest.Wait()
				if len(calls) != 0 {
					t.Fatal("age-eligible projects flushed before the interval")
				}
				time.Sleep(c.FlushInterval / 2)
				synctest.Wait()
				if len(calls) != 1 {
					t.Fatalf("age trigger started %d cycles", len(calls))
				}
				group := <-calls
				if len(group.batches) != 2 || group.trigger != groupTimer {
					t.Fatalf("age trigger grouped %d projects", len(group.batches))
				}
				time.Sleep(time.Millisecond)
				acceptGroupedTestBatch(t, b, "a", 1)
				acceptGroupedTestBatch(t, b, "c", 2)
				synctest.Wait()
				if len(calls) != 0 || b.Snapshot().Inflight != 2 || len(group.batches[0].Events) != 1 {
					t.Fatal("pending events joined or bypassed the cycle in flight")
				}
				close(group.finish)
				synctest.Wait()
				if len(calls) != 1 {
					t.Fatalf("pressure triggered %d groups after the first group finished", len(calls))
				}
				next := <-calls
				if next.trigger != groupPressure || len(next.batches) != 2 || next.batches[0].ProjectID != "a" || len(next.batches[0].Events) != 1 ||
					next.batches[0].ID == group.batches[0].ID || next.batches[1].ProjectID != "c" || len(next.batches[1].Events) != 2 {
					t.Fatalf("pressure departure did not board the waiting projects: %v", next.batches)
				}
				close(next.finish)
				acceptGroupedTestBatch(t, b, "d", 1)
				time.Sleep(c.FlushInterval - time.Millisecond - time.Nanosecond)
				synctest.Wait()
				if len(calls) != 0 {
					t.Fatal("sent a third group before the next tick")
				}
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				if len(calls) != 1 {
					t.Fatalf("pressure departure changed the next scheduled tick: %d groups", len(calls))
				}
				last := <-calls
				if last.trigger != groupTimer || len(last.batches) != 1 || last.batches[0].ProjectID != "d" {
					t.Fatalf("next tick boarded unexpected work: %+v", last)
				}
				close(last.finish)
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
				if notifications != 3 {
					t.Fatalf("got %d maintenance notifications for three departures", notifications)
				}
			})
		})
	}
}

func TestGroupedFlushAdaptiveCadence(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.FlushInterval = 30 * time.Second
		c.MaxEvents, c.ProjectMaxEvents = 100, 100
		c.TraceFlushes = true
		start := time.Now()
		lastSample, cpu := start, time.Second
		busy := false
		departures := make(chan FlushDeparture, 4)
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: c.MaxBytes, MaxDuration: time.Second,
			AdaptiveCPUTime: func() (time.Duration, int) {
				elapsed := time.Since(lastSample)
				lastSample = time.Now()
				if busy {
					cpu += elapsed * 2
				} else {
					cpu += elapsed / 4
				}
				return cpu, 2
			},
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				departures <- *LiveFlushBoarding(ctx).Departure
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		synctest.Wait()
		for _, tc := range []struct {
			name     string
			events   int
			cpuBusy  bool
			interval time.Duration
		}{
			{"light", 1, false, 5 * time.Second},
			{"busy capture", 5, false, 30 * time.Second},
			{"busy worker CPU", 1, true, 30 * time.Second},
			{"back to light", 1, false, 5 * time.Second},
		} {
			busy = tc.cpuBusy
			acceptGroupedTestBatch(t, b, "a", tc.events)
			time.Sleep(tc.interval - time.Nanosecond)
			synctest.Wait()
			if len(departures) != 0 {
				t.Fatalf("%s departed early", tc.name)
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if len(departures) != 1 {
				t.Fatalf("%s had %d departures", tc.name, len(departures))
			}
			if got := <-departures; got.Trigger != groupTimer || got.Interval != tc.interval {
				t.Fatalf("%s departure = %+v, want timer %s", tc.name, got, tc.interval)
			}
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushAdaptiveTimerGate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		maxInterval time.Duration
		events      int
		bytes       int64
		cpuTime     time.Duration
		recentCycle time.Duration
		want        time.Duration
	}{
		{"light", 30 * time.Second, 500, 1 << 20, time.Second, time.Second, 5 * time.Second},
		{"large events", 30 * time.Second, 500, 4 << 20, time.Second, time.Second, 30 * time.Second},
		{"many events", 30 * time.Second, 5000, 1 << 20, time.Second, time.Second, 30 * time.Second},
		{"CPU busy", 30 * time.Second, 500, 1 << 20, 6 * time.Second, time.Second, 30 * time.Second},
		{"CPU unavailable", 30 * time.Second, 500, 1 << 20, 0, time.Second, 30 * time.Second},
		{"slow previous train", 30 * time.Second, 500, 1 << 20, time.Second, 5 * time.Second, 30 * time.Second},
		{"short configured max", 3 * time.Second, 5000, 4 << 20, 6 * time.Second, time.Second, 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := testBufferConfig()
			c.FlushInterval = tc.maxInterval
			start := time.Now()
			cpu := time.Second
			c.FlushGroup = &FlushGroupConfig{MaxBytes: c.MaxBytes, AdaptiveCPUTime: func() (time.Duration, int) {
				return cpu, 2
			}}
			b := &Buffer{config: c, events: tc.events, bytes: tc.bytes}
			s := groupedSchedule{recentCycle: tc.recentCycle}
			b.resetGroupTimer(start, &s)
			cpu += tc.cpuTime
			if tc.cpuTime == 0 {
				cpu = 0
			}
			now := start.Add(min(minAdaptiveFlushInterval, tc.maxInterval))
			due := b.adaptiveGroupTimerDue(now, &s)
			if due != (tc.want <= now.Sub(start)) || s.interval != tc.want || !s.nextTick.Equal(start.Add(tc.want)) {
				t.Fatalf("adaptive due=%v, interval=%s, next=%s, want departure at %s", due, s.interval, s.nextTick.Sub(start), tc.want)
			}
			if !b.adaptiveGroupTimerDue(start.Add(tc.want), &s) {
				t.Fatal("timer did not depart at its selected interval")
			}
		})
	}
}

func TestGroupedFlushAdaptivePressure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.FlushInterval = 30 * time.Second
		c.MaxEvents, c.ProjectMaxEvents = 100, 8
		c.TraceFlushes = true
		start := time.Now()
		departures := make(chan FlushDeparture, 2)
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: c.MaxBytes, MaxDuration: time.Second,
			AdaptiveCPUTime: func() (time.Duration, int) {
				return time.Second + time.Since(start)/4, 2
			},
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				departures <- *LiveFlushBoarding(ctx).Departure
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		synctest.Wait()
		acceptGroupedTestBatch(t, b, "a", 5)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		if len(departures) != 0 {
			t.Fatal("short timer flushed a busy queue")
		}
		acceptGroupedTestBatch(t, b, "a", 1)
		synctest.Wait()
		if len(departures) != 1 {
			t.Fatal("project pressure did not bypass the deferred timer")
		}
		if got := <-departures; got.Trigger != groupPressure || got.Events != 6 {
			t.Fatalf("pressure departure = %+v", got)
		}
		acceptGroupedTestBatch(t, b, "a", 1)
		time.Sleep(24 * time.Second)
		synctest.Wait()
		if len(departures) != 1 {
			t.Fatal("pressure departure moved the original timer")
		}
		if got := <-departures; got.Trigger != groupTimer || got.Interval != c.FlushInterval {
			t.Fatalf("timer departure = %+v", got)
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushAdaptiveSlowTrainKeepsMax(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.FlushInterval = 30 * time.Second
		c.TraceFlushes = true
		start := time.Now()
		departures := make(chan FlushDeparture, 2)
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: c.MaxBytes, MaxDuration: 10 * time.Second,
			AdaptiveCPUTime: func() (time.Duration, int) {
				return time.Second + time.Since(start)/4, 2
			},
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				departures <- *LiveFlushBoarding(ctx).Departure
				time.Sleep(6 * time.Second)
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		synctest.Wait()
		acceptGroupedTestBatch(t, b, "a", 1)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if len(departures) != 1 {
			t.Fatal("first light train did not depart")
		}
		<-departures
		acceptGroupedTestBatch(t, b, "a", 1)
		// The preceding train is still running at the nominal short timer.
		// It must not shift the deadline for the waiting event to 30s after
		// its completion; the original departure phase remains the anchor.
		time.Sleep(c.FlushInterval - time.Nanosecond)
		synctest.Wait()
		if len(departures) != 0 {
			t.Fatal("slow previous train did not hold the longer cadence")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if len(departures) != 1 {
			t.Fatal("slow previous train shifted the maximum timer")
		}
		if got := <-departures; got.Trigger != groupTimer || got.Interval != c.FlushInterval {
			t.Fatalf("timer departure = %+v", got)
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushFixedCadenceBoardsEveryProject(t *testing.T) {
	t.Parallel()
	for _, period := range []time.Duration{10 * time.Second, 30 * time.Second} {
		t.Run(period.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const projects, hotBatches, hotSize = 100, 42, 100
				c := testBufferConfig()
				c.FlushInterval = period
				c.MaxProjects = 32
				c.TraceFlushes = true
				c.Metrics = observability.NewRegistry("hosted")
				departures := make(chan FlushDeparture, 2)
				c.FlushGroup = &FlushGroupConfig{
					MaxBytes: 64 << 20, MaxDuration: 25 * time.Second,
					Writer: func(ctx context.Context, batches []FlushBatch) []error {
						if len(batches) != projects || batches[0].ProjectID != "hot" || len(batches[0].Events) != hotBatches*hotSize {
							t.Errorf("train boarded %d projects or did not board the hot project's entire queue", len(batches))
						}
						select {
						case departures <- *LiveFlushBoarding(ctx).Departure:
						default:
							t.Error("train departed more often than expected")
						}
						return make([]error, len(batches))
					},
				}
				b := newTestBuffer(t, c, unexpectedSingleFlush(t))
				synctest.Wait()
				start := time.Now()
				for cycle := 1; cycle <= 2; cycle++ {
					for i := 1; i < projects; i++ {
						acceptGroupedTestBatch(t, b, fmt.Sprintf("project-%03d", i), 1)
					}
					for range hotBatches {
						acceptGroupedTestBatch(t, b, "hot", hotSize)
						time.Sleep(period / (hotBatches + 1))
					}
					tick := start.Add(time.Duration(cycle) * period)
					time.Sleep(time.Until(tick) - time.Nanosecond)
					synctest.Wait()
					if count := len(departures); count != 0 {
						t.Fatalf("cycle %d started early with %d departures", cycle, count)
					}
					time.Sleep(time.Nanosecond)
					synctest.Wait()
					if count := len(departures); count != 1 {
						t.Fatalf("cycle %d had %d departures, want 1", cycle, count)
					}
					got := <-departures
					if got.Trigger != groupTimer || got.Closure != "time" || got.LeftBehind != 0 || got.Interval != period ||
						got.Events != projects-1+hotBatches*hotSize || got.Bytes <= c.FlushBytes {
						t.Fatalf("unexpected departure %+v", got)
					}
				}
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
				var metrics strings.Builder
				c.Metrics.Write(&metrics, nil)
				if want := `porcupine_flush_train_departures_total{profile="hosted",trigger="timer",closure="time"} 2`; !strings.Contains(metrics.String(), want) {
					t.Fatalf("missing counter %q in %s", want, metrics.String())
				}
			})
		})
	}
}

func TestGroupedFlushBoardsOldestAndPressureProjects(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.ProjectMaxEvents = 2
		var calls [][]string
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: 3*bufferedInputBytes(testBufferBatch("oldest", 1).Events[0]) + 64, MaxDuration: time.Second,
			Writer: func(_ context.Context, batches []FlushBatch) []error {
				var projects []string
				for _, batch := range batches {
					projects = append(projects, batch.ProjectID)
				}
				calls = append(calls, projects)
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		for _, project := range []string{"oldest", "recent"} {
			acceptGroupedTestBatch(t, b, project, 1)
			time.Sleep(time.Nanosecond)
		}
		acceptGroupedTestBatch(t, b, "urgent", 2)
		synctest.Wait()
		if want := [][]string{{"oldest", "urgent"}, {"recent"}}; !slices.EqualFunc(calls, want, slices.Equal[[]string]) {
			t.Fatalf("groups %v, want %v", calls, want)
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushWorkerPressureBoardsSmallProjects(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.MaxEvents, c.ProjectMaxEvents = 10, 10
		calls := make(chan []FlushBatch, 1)
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: c.MaxBytes, MaxDuration: time.Second,
			Writer: func(_ context.Context, batches []FlushBatch) []error {
				calls <- batches
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		for _, project := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
			acceptGroupedTestBatch(t, b, project, 1)
		}
		synctest.Wait()
		if len(calls) != 0 {
			t.Fatal("worker flushed small projects below the queue pressure threshold")
		}
		acceptGroupedTestBatch(t, b, "i", 1)
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("worker pressure started %d cycles, want 1", len(calls))
		}
		if group := <-calls; len(group) != 9 {
			t.Fatalf("worker pressure boarded %d projects, want 9", len(group))
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushUsesSealedPrefixForByteLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		eventBytes := bufferedInputBytes(testBufferBatch("p", 1).Events[0])
		calls := make(chan []FlushBatch, 3)
		finish := make(chan struct{})
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: 2*eventBytes + 64, MaxDuration: time.Second,
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				calls <- batches
				select {
				case <-finish:
				case <-ctx.Done():
				}
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		acceptGroupedTestBatch(t, b, "p", 2)
		time.Sleep(c.FlushInterval)
		synctest.Wait()
		for range 3 {
			acceptGroupedTestBatch(t, b, "p", 1)
		}
		close(finish)
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(calls) != 3 {
			t.Fatalf("got %d grouped flushes, want 3", len(calls))
		}
		for _, count := range []int{2, 2, 1} {
			if group := <-calls; len(group) != 1 || len(group[0].Events) != count {
				t.Fatalf("grouped flush %v did not take a bounded prefix of %d events", group, count)
			}
		}
	})
}

func TestGroupedFlushOversizedRequestCanProceedDuringAnotherTrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.MaxFlushes = 2
		groupStarted, finishGroup := make(chan struct{}), make(chan struct{})
		single := make(chan FlushBatch, 1)
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes:    2 * bufferedInputBytes(testBufferBatch("a", 1).Events[0]),
			MaxDuration: time.Second,
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				close(groupStarted)
				select {
				case <-finishGroup:
				case <-ctx.Done():
				}
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, func(_ context.Context, batch FlushBatch) error {
			single <- batch
			return nil
		})
		acceptGroupedTestBatch(t, b, "a", 1)
		time.Sleep(c.FlushInterval)
		<-groupStarted
		acceptGroupedTestBatch(t, b, "b", 3)
		synctest.Wait()
		if len(single) != 1 {
			t.Fatal("oversized request did not reach the fallback slot")
		}
		if batch := <-single; batch.ProjectID != "b" || len(batch.Events) != 3 || batch.CanSplit() {
			t.Fatalf("fallback did not receive the whole request: %+v", batch)
		}
		close(finishGroup)
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushProjectBorrowsCapacity(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"events", "bytes"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			for _, reserve := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					c := testBufferConfig()
					workerHalf := 16
					if reserve {
						workerHalf = 8
					}
					if kind == "events" {
						c.ProjectMaxEvents, c.MaxEvents = 4, 2*workerHalf
					} else {
						charge := bufferedInputBytes(testBufferBatch("p", 1).Events[0])
						c.ProjectMaxBytes, c.FlushBytes = 4*charge, 4*charge
						c.MaxBytes = 2 * (int64(workerHalf)*charge + 2*(bufferedProjectOverhead+1))
					}
					finish := make(chan struct{})
					c.FlushGroup = &FlushGroupConfig{
						MaxBytes: c.MaxBytes, MaxDuration: time.Second, BorrowProjectCapacity: true,
						Writer: func(ctx context.Context, batches []FlushBatch) []error {
							select {
							case <-finish:
							case <-ctx.Done():
							}
							return make([]error, len(batches))
						},
					}
					b := newTestBuffer(t, c, unexpectedSingleFlush(t))
					acceptGroupedTestBatch(t, b, "p", 4)
					synctest.Wait()
					if b.Snapshot().Inflight != 1 {
						t.Fatal("expected the first project to be in flight")
					}
					borrow := 4
					if reserve {
						acceptGroupedTestBatch(t, b, "q", 2)
						borrow = 2
					}
					acceptGroupedTestBatch(t, b, "p", borrow)
					_, err := b.Accept(t.Context(), testBufferBatch("p", 1), Peer{}, false)
					var failure *Failure
					if !errors.As(err, &failure) || !failure.Pressure {
						t.Fatalf("borrowed past bound (worker reserve %v): %v", reserve, err)
					}
					acceptGroupedTestBatch(t, b, "q", 1)
					close(finish)
					if err := b.Drain(t.Context()); err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}

func TestGroupedFlushRetriesAtNextTick(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.FlushInterval = time.Second
		c.RetryMin = 10 * time.Millisecond
		maxDuration := 100 * time.Millisecond
		calls := make(chan []FlushBatch, 2)
		attempts := 0
		c.FlushGroup = &FlushGroupConfig{
			MaxBytes: c.MaxBytes, MaxDuration: maxDuration,
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				attempts++
				calls <- slices.Clone(batches)
				if attempts == 1 {
					<-ctx.Done()
					return []error{ctx.Err(), nil}
				}
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		acceptGroupedTestBatch(t, b, "a", 1)
		acceptGroupedTestBatch(t, b, "b", 1)
		time.Sleep(c.FlushInterval)
		synctest.Wait()
		if len(calls) != 1 || b.Snapshot().Inflight != 2 {
			t.Fatal("age tick did not start a two-member cycle")
		}
		first := <-calls
		time.Sleep(maxDuration + c.RetryMin)
		synctest.Wait()
		if snapshot := b.Snapshot(); len(calls) != 0 || snapshot.Events != 1 || snapshot.Inflight != 0 || !snapshot.failed {
			t.Fatalf("group timeout did not release its successful member and defer its retry: %+v", snapshot)
		}
		acceptGroupedTestBatch(t, b, "c", 1)
		time.Sleep(c.FlushInterval - maxDuration - c.RetryMin)
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("next tick scheduled %d retries", len(calls))
		}
		retry := <-calls
		if len(retry) != 2 || retry[0].ProjectID != "a" || retry[0].ID != first[0].ID || retry[1].ProjectID != "c" {
			t.Fatalf("retry changed its batch or left the healthy peer behind: %v", retry)
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGroupedFlushDeferredRetryUsesProjectPressure(t *testing.T) {
	t.Parallel()
	for _, limit := range []string{"events", "bytes"} {
		t.Run(limit, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := testBufferConfig()
				c.FlushInterval = 30 * time.Second
				c.RetryMin = 10 * time.Millisecond
				if limit == "events" {
					c.ProjectMaxEvents = 4
				} else {
					c.ProjectMaxBytes = 4*bufferedInputBytes(testBufferBatch("busy", 1).Events[0]) - 64
					c.FlushBytes = c.ProjectMaxBytes
				}
				calls := make(chan FlushBatch, 2)
				attempt := 0
				c.FlushGroup = &FlushGroupConfig{
					MaxBytes: c.MaxBytes, MaxDuration: time.Second,
					Writer: func(_ context.Context, batches []FlushBatch) []error {
						calls <- batches[0]
						attempt++
						if attempt == 1 {
							return []error{ErrFlushDeferred}
						}
						return []error{nil}
					},
				}
				b := newTestBuffer(t, c, unexpectedSingleFlush(t))
				acceptGroupedTestBatch(t, b, "busy", 2)
				synctest.Wait()
				if len(calls) != 0 {
					t.Fatal("initial batch flushed before the age tick")
				}
				time.Sleep(c.FlushInterval)
				synctest.Wait()
				first := nextFlush(t, calls)
				time.Sleep(time.Nanosecond)
				acceptGroupedTestBatch(t, b, "busy", 1)
				time.Sleep(c.RetryMin - 2*time.Nanosecond)
				synctest.Wait()
				if len(calls) != 0 {
					t.Fatal("pressure bypassed the retry backoff")
				}
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				if len(calls) != 1 {
					t.Fatalf("pressure scheduled %d retries when backoff elapsed, want 1", len(calls))
				}
				retry := <-calls
				if retry.ID != first.ID || len(retry.Events) != 2 {
					t.Fatalf("retry changed the sealed batch: %v", retry)
				}
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestGroupedFlushJournalRestoresFailedMember(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "worker.sqlite")
	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	if _, err := db.ExecContext(t.Context(), `CREATE TABLE requests (
		seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, batch_id TEXT,
		admitted_at INTEGER NOT NULL, payload BLOB NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	first := make(chan []FlushBatch, 1)
	c := testBufferConfig()
	c.RetryMin, c.RetryMax = time.Hour, time.Hour
	c.FlushGroup = &FlushGroupConfig{
		MaxBytes: c.MaxBytes, MaxDuration: time.Second,
		Writer: func(_ context.Context, batches []FlushBatch) []error {
			first <- batches
			return []error{nil, errors.New("publication unavailable")}
		},
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	start := func(ctx context.Context, db *sql.DB) *Buffer {
		t.Helper()
		b, err := NewJournalBuffer(t.Context(), ctx, c, unexpectedSingleFlush(t), nil, nil, db, func() error { return nil })
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		return b
	}
	b := start(ctx, db)
	acceptGroupedTestBatch(t, b, "b", 1)
	acceptGroupedTestBatch(t, b, "a", 1)
	b.StopAdmission()
	waitBuffer(t, b, func(s BufferSnapshot) bool { return s.Events == 1 && s.failed && s.Inflight == 0 })
	group := <-first
	if len(group) != 2 || group[0].ProjectID != "a" || group[1].ProjectID != "b" {
		t.Fatalf("unexpected journaled group %v", group)
	}
	stop()
	drain, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := b.Drain(drain); err == nil || drain.Err() != nil {
		t.Fatalf("expected a stopped worker with a journaled member, got %v", err)
	}
	replayed := make(chan []FlushBatch, 1)
	c.FlushGroup.Writer = func(_ context.Context, batches []FlushBatch) []error {
		replayed <- batches
		return make([]error, len(batches))
	}
	if err := start(drain, open()).Drain(drain); err != nil {
		t.Fatal(err)
	}
	groupReplay := <-replayed
	if len(groupReplay) != 1 || groupReplay[0].ProjectID != "b" || groupReplay[0].ID != group[1].ID {
		t.Fatalf("journal replay changed member ownership or batch ID: %v", groupReplay)
	}
}

func TestGroupedFlushJournalAtomicSealAndReplay(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"ABORT, 'seal failed'", "IGNORE"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "worker.sqlite")
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			exec := func(sql string) {
				t.Helper()
				if _, err := db.ExecContext(t.Context(), sql); err != nil {
					t.Fatal(err)
				}
			}
			exec(`CREATE TABLE requests (
				seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, batch_id TEXT,
				admitted_at INTEGER NOT NULL, payload BLOB NOT NULL);
				CREATE INDEX requests_project_batch ON requests(project_id,batch_id,seq)`)
			now := time.Now()
			c := testBufferConfig()
			c.Clock = func() time.Time { return now }
			calls := make(chan []FlushBatch, 2)
			c.FlushGroup = &FlushGroupConfig{
				MaxBytes: c.MaxBytes, MaxDuration: time.Second,
				Writer: func(_ context.Context, batches []FlushBatch) []error {
					calls <- batches
					return make([]error, len(batches))
				},
			}
			// Drive the actual scheduler without its timer goroutine so a
			// failed journal transaction can be inspected before any retry.
			b := &Buffer{
				ctx: t.Context(), config: c, writer: unexpectedSingleFlush(t),
				journal: &journal{db: db}, projects: make(map[string]*bufferedProject),
				notify: make(chan struct{}, 1), completed: make(chan flushCompletion, 3),
			}
			for _, project := range []string{"a", "b", "c"} {
				for request, count := range []int{2, 1} {
					batch := testBufferBatch(project, count)
					for i := range batch.Events {
						batch.Events[i].Event.MessageID = fmt.Sprintf("%s-%d-%d", project, request, i)
					}
					if _, err := b.Accept(t.Context(), batch, Peer{}, false); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := b.sealPending([]pendingSeal{b.prepareSeal("c", b.projects["c"])}); err != nil {
				t.Fatal(err)
			}
			sealedID := b.projects["c"].ready[0].ID
			acceptGroupedTestBatch(t, b, "c", 1)
			before := b.Snapshot()
			pending := make(map[string][]BufferedEvent)
			for project, p := range b.projects {
				pending[project] = slices.Clone(p.pending)
			}
			// Fail only after a's UPDATE succeeded. IGNORE also exercises
			// the affected-request count guard when SQLite returns no error.
			exec(`CREATE TRIGGER fail_seal BEFORE UPDATE OF batch_id ON requests
				WHEN NEW.project_id='b' AND EXISTS (
					SELECT 1 FROM requests WHERE project_id='a' AND batch_id IS NOT NULL
				) BEGIN SELECT RAISE(` + action + `); END`)
			b.draining = true
			var schedule groupedSchedule
			wait := c.FlushInterval
			b.scheduleGrouped(now, &schedule, &wait)
			if b.running != 0 || len(calls) != 0 || wait != c.RetryMin {
				t.Fatalf("failed seal started a group or did not back off: running=%d wait=%v", b.running, wait)
			}
			after := b.Snapshot()
			if after.Events != before.Events || after.Bytes != before.Bytes || after.Oldest != before.Oldest {
				t.Fatalf("failed seal changed queue occupancy: before=%+v after=%+v", before, after)
			}
			for project, p := range b.projects {
				if !reflect.DeepEqual(p.pending, pending[project]) || p.oldest != pending[project][0].AdmittedAt {
					t.Fatalf("failed seal changed pending queue for %s", project)
				}
				if project == "c" {
					if len(p.ready) != 1 || p.ready[0].ID != sealedID || p.admissionBlocked {
						t.Fatal("failed seal changed a presealed member")
					}
				} else if len(p.ready) != 0 || !p.admissionBlocked || p.retryDelay != c.RetryMin {
					t.Fatalf("failed seal published or did not back off %s", project)
				}
			}
			var sealedRows int
			if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM requests
				WHERE project_id IN ('a','b') AND batch_id IS NOT NULL`).Scan(&sealedRows); err != nil || sealedRows != 0 {
				t.Fatalf("failed seal leaked %d durable batch rows: %v", sealedRows, err)
			}
			exec("DROP TRIGGER fail_seal")
			now = now.Add(c.RetryMin)
			b.scheduleGrouped(now, &schedule, &wait)
			var first []FlushBatch
			select {
			case first = <-calls:
			case <-time.After(2 * time.Second):
				t.Fatal("retry did not start group")
			}
			if len(first) != 3 || first[2].ID != sealedID {
				t.Fatalf("retry lost a member or changed its stable ID: %v", first)
			}
			for i, project := range []string{"a", "b", "c"} {
				batch := first[i]
				if batch.ProjectID != project || len(batch.Events) != 3 || batch.Events[0].requestEnd ||
					!batch.Events[1].requestEnd || !batch.Events[2].requestEnd {
					t.Fatalf("retry changed member or request boundaries: %v", batch)
				}
				for n, message := range []string{project + "-0-0", project + "-0-1", project + "-1-0"} {
					if batch.Events[n].Input.Event.MessageID != message {
						t.Fatal("retry changed request order")
					}
				}
			}
			// Simulate termination before the writer acknowledgment reaches
			// the scheduler. A fresh worker must recover all three IDs and
			// the still-pending followup for the presealed member.
			for range first {
				<-b.completed
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			restored := &Buffer{projects: make(map[string]*bufferedProject)}
			if err := (journal{db: reopened}).load(t.Context(), restored); err != nil {
				t.Fatal(err)
			}
			for _, batch := range first {
				p := restored.projects[batch.ProjectID]
				if len(p.ready) != 1 || p.ready[0].ID != batch.ID || !reflect.DeepEqual(p.ready[0].Events, batch.Events) {
					t.Fatalf("restart changed durable batch for %s", batch.ProjectID)
				}
				if !reflect.DeepEqual(p.pending, b.projects[batch.ProjectID].pending) {
					t.Fatalf("restart changed pending tail for %s", batch.ProjectID)
				}
			}
			if restored.events != before.Events || restored.bytes != before.Bytes {
				t.Fatal("restart changed total queue occupancy")
			}
		})
	}
}

func TestGroupedFlushDeferredMemberKeepsJournalAdmission(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "worker.sqlite")
	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	if _, err := db.ExecContext(t.Context(), `CREATE TABLE requests (
		seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, batch_id TEXT,
		admitted_at INTEGER NOT NULL, payload BLOB NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	c := testBufferConfig()
	c.ProjectMaxEvents = 2
	c.FlushInterval = time.Millisecond
	c.RetryMin, c.RetryMax = time.Hour, time.Hour
	attempted := make(chan FlushBatch, 1)
	c.FlushGroup = &FlushGroupConfig{
		MaxBytes: c.MaxBytes, MaxDuration: time.Second,
		Writer: func(_ context.Context, batches []FlushBatch) []error {
			attempted <- batches[0]
			return []error{ErrFlushDeferred}
		},
	}
	start := func(ctx context.Context, db *sql.DB) *Buffer {
		t.Helper()
		b, err := NewJournalBuffer(t.Context(), ctx, c, unexpectedSingleFlush(t), nil, nil, db, func() error { return nil })
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		return b
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	b := start(ctx, db)
	acceptGroupedTestBatch(t, b, "busy", 1)
	waitBuffer(t, b, func(s BufferSnapshot) bool { return s.failed && s.Inflight == 0 })
	original := nextFlush(t, attempted)

	followup := testBufferBatch("busy", 1)
	followup.Events[0].Event.MessageID = "after-deferral"
	result, err := b.Accept(t.Context(), followup, Peer{}, true)
	ack, ok := result.(BufferedResult)
	if err != nil || !ok || !ack.Journaled || len(ack.Receipts) != 1 || ack.Receipts[0].MessageID != "after-deferral" {
		t.Fatalf("admission during deferral: result=%+v err=%v", result, err)
	}
	if _, err := b.Accept(t.Context(), followup, Peer{}, false); err == nil || err.Error() != "buffer is full" {
		t.Fatalf("admission exceeded the project limit: %v", err)
	}
	stop()
	drain, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := b.Drain(drain); err == nil || drain.Err() != nil {
		t.Fatalf("expected a stopped worker with journaled requests, got %v", err)
	}

	replayed := make(chan FlushBatch, 2)
	c.FlushGroup.Writer = func(_ context.Context, batches []FlushBatch) []error {
		for _, batch := range batches {
			replayed <- batch
		}
		return make([]error, len(batches))
	}
	if err := start(drain, open()).Drain(drain); err != nil {
		t.Fatal(err)
	}
	first, second := nextFlush(t, replayed), nextFlush(t, replayed)
	if first.ID != original.ID || len(first.Events) != 1 || first.Events[0].Input.Event.MessageID != "stable-message" ||
		len(second.Events) != 1 || second.Events[0].Input.Event.MessageID != "after-deferral" {
		t.Fatalf("journal replay changed batch identity or admission order: %v, %v", first, second)
	}
}

func unexpectedSingleFlush(t *testing.T) FlushFunc {
	t.Helper()
	return func(_ context.Context, batch FlushBatch) error {
		t.Errorf("unexpected single flush of %q", batch.ProjectID)
		return nil
	}
}

func acceptGroupedTestBatch(t *testing.T, b *Buffer, project string, count int) {
	t.Helper()
	if _, err := b.Accept(t.Context(), testBufferBatch(project, count), Peer{}, false); err != nil {
		t.Fatal(err)
	}
}
