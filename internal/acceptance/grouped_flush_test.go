package acceptance

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestGroupedFlushBoundsAndOrder(t *testing.T) {
	t.Parallel()
	for _, limit := range []string{"projects", "bytes"} {
		t.Run(limit, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := testBufferConfig()
				c.MaxFlushes = 1
				c.TraceFlushes = true
				var calls [][]string
				var departures []FlushDeparture
				var notifications int
				c.FlushGroup = &FlushGroupConfig{
					MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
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
				if limit == "projects" {
					c.FlushGroup.MaxProjects = 2
				} else {
					c.FlushGroup.MaxBytes = 2*bufferedInputBytes(testBufferBatch("a", 1).Events[0]) + 64
				}
				b := newTestBuffer(t, c, unexpectedSingleFlush(t))
				charges := make(map[string]int64)
				for _, project := range []string{"z", "b", "c", "a", "y"} {
					batch := testBufferBatch(project, 1)
					charges[project] = bufferedInputBytes(batch.Events[0])
					if _, err := b.Accept(t.Context(), batch, Peer{}, false); err != nil {
						t.Fatal(err)
					}
					time.Sleep(time.Nanosecond)
				}
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
				want := [][]string{{"b", "z"}, {"a", "c"}, {"y"}}
				if !slices.EqualFunc(calls, want, slices.Equal[[]string]) {
					t.Fatalf("group calls %v, want %v", calls, want)
				}
				closure := "bytes"
				if limit == "projects" {
					closure = "project_count"
				}
				if notifications != 0 || len(departures) != len(want) {
					t.Fatalf("got %d maintenance notifications and %d traces for %d drain departures", notifications, len(departures), len(want))
				}
				for i, projects := range want {
					count := len(projects)
					var bytes int64
					for _, project := range projects {
						bytes += charges[project]
					}
					wantClosure := closure
					if i == 2 {
						wantClosure = "time"
					}
					want := FlushDeparture{Trigger: groupDrain, Closure: wantClosure, Interval: c.FlushInterval,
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
				calls := make(chan call, 2)
				c := testBufferConfig()
				c.TraceFlushes = true
				var notifications int
				c.MaxFlushes = 2
				c.FlushInterval = time.Minute
				if limit == "events" {
					c.ProjectMaxEvents = 6
				} else {
					c.FlushBytes = 2 * bufferedInputBytes(testBufferBatch("c", 1).Events[0])
				}
				c.FlushGroup = &FlushGroupConfig{
					MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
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
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
				if notifications != 2 {
					t.Fatalf("got %d maintenance notifications for two departures", notifications)
				}
			})
		})
	}
}

func TestAdaptiveGroupedFlushReschedulesTimerAfterSlowCycle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.FlushInterval = 30 * time.Second
		c.TraceFlushes = true
		departures := make(chan FlushDeparture, 2)
		c.FlushGroup = &FlushGroupConfig{
			Adaptive: true, MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: 10 * time.Second,
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				departures <- *LiveFlushBoarding(ctx).Departure
				time.Sleep(4 * time.Second)
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		acceptGroupedTestBatch(t, b, "a", 1)
		time.Sleep(10*time.Second - time.Nanosecond)
		if len(departures) != 0 {
			t.Fatal("adaptive timer departed too early")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if len(departures) != 1 {
			t.Fatal("first adaptive train did not depart at 10 seconds")
		}
		if got := <-departures; got.Trigger != groupTimer || got.Interval != 10*time.Second {
			t.Fatalf("unexpected first departure %+v", got)
		}
		time.Sleep(time.Nanosecond)
		acceptGroupedTestBatch(t, b, "b", 1)
		time.Sleep(15*time.Second - 2*time.Nanosecond)
		if len(departures) != 0 {
			t.Fatal("slow cycle did not extend the next departure")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if len(departures) != 1 {
			t.Fatal("second adaptive train did not depart after 15 seconds")
		}
		if got := <-departures; got.Trigger != groupTimer || got.Interval != 15*time.Second {
			t.Fatalf("unexpected second departure %+v", got)
		}
		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAdaptiveGroupedFlushShortensOnPressure(t *testing.T) {
	t.Parallel()
	config := BufferConfig{FlushInterval: 30 * time.Second, FlushGroup: &FlushGroupConfig{Adaptive: true}}
	now := time.Now()
	s := newGroupedSchedule(now, config)
	s.departedAt, s.activeTrigger = now, groupTimer
	for range 10 {
		s.observe(config, 4*time.Second)
	}
	if s.interval != 30*time.Second || !s.nextTick.Equal(now.Add(s.interval)) {
		t.Fatalf("slow timer cycles exceeded the maximum: %+v", s)
	}
	s.activeTrigger = groupPressure
	for range 10 {
		s.observe(config, 4*time.Second)
	}
	if s.interval != 10*time.Second || !s.nextTick.Equal(now.Add(s.interval)) {
		t.Fatalf("pressure did not shorten the timer to the minimum: %+v", s)
	}
}

func TestGroupedFlushBoardsOldestAndPressureProjects(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := testBufferConfig()
		c.ProjectMaxEvents = 6
		var calls [][]string
		c.FlushGroup = &FlushGroupConfig{
			MaxProjects: 2, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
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
		for _, project := range []string{"oldest", "waiting"} {
			acceptGroupedTestBatch(t, b, project, 1)
			time.Sleep(time.Nanosecond)
		}
		acceptGroupedTestBatch(t, b, "hot", 2)
		synctest.Wait()
		if want := [][]string{{"hot", "oldest"}, {"waiting"}}; !slices.EqualFunc(calls, want, slices.Equal[[]string]) {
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
		c.MaxEvents, c.ProjectMaxEvents = 8, 8
		calls := make(chan []FlushBatch, 1)
		c.FlushGroup = &FlushGroupConfig{
			MaxProjects: 8, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
			Writer: func(_ context.Context, batches []FlushBatch) []error {
				calls <- batches
				return make([]error, len(batches))
			},
		}
		b := newTestBuffer(t, c, unexpectedSingleFlush(t))
		for _, project := range []string{"a", "b", "c", "d", "e"} {
			acceptGroupedTestBatch(t, b, project, 1)
		}
		synctest.Wait()
		if len(calls) != 0 {
			t.Fatal("worker flushed small projects below the queue pressure threshold")
		}
		acceptGroupedTestBatch(t, b, "f", 1)
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("worker pressure started %d cycles, want 1", len(calls))
		}
		if group := <-calls; len(group) != 6 {
			t.Fatalf("worker pressure boarded %d projects, want 6", len(group))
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
		c.FlushEvents = 2
		eventBytes := bufferedInputBytes(testBufferBatch("p", 1).Events[0])
		calls := make(chan []FlushBatch, 3)
		finish := make(chan struct{})
		c.FlushGroup = &FlushGroupConfig{
			MaxProjects: 4, MaxBytes: 2 * eventBytes, MaxDuration: time.Second,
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
						MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second, BorrowProjectCapacity: true,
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
		c.FlushGroup = &FlushGroupConfig{
			MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: maxDuration,
			Writer: func(ctx context.Context, batches []FlushBatch) []error {
				calls <- slices.Clone(batches)
				if len(batches) == 2 {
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
		time.Sleep(c.FlushInterval - maxDuration - c.RetryMin)
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("next tick scheduled %d retries", len(calls))
		}
		retry := <-calls
		if len(retry) != 1 || retry[0].ProjectID != "a" || retry[0].ID != first[0].ID {
			t.Fatalf("retry changed project or batch ID: %v", retry)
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
					c.ProjectMaxEvents = 9
				} else {
					c.FlushBytes = 3 * bufferedInputBytes(testBufferBatch("busy", 1).Events[0])
				}
				calls := make(chan FlushBatch, 2)
				attempt := 0
				c.FlushGroup = &FlushGroupConfig{
					MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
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
		MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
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

func TestGroupedFlushDeferredMemberKeepsJournalAdmission(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"coordinator busy", ErrFlushDeferred},
		{"upload timeout", errors.Join(ErrFlushUploadTimeout, context.DeadlineExceeded)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkDeferredMemberKeepsJournalAdmission(t, tc.err)
		})
	}
}

func checkDeferredMemberKeepsJournalAdmission(t *testing.T, flushErr error) {
	t.Helper()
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
	c.RetryMin, c.RetryMax = time.Hour, time.Hour
	attempted := make(chan FlushBatch, 1)
	c.FlushGroup = &FlushGroupConfig{
		MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
		Writer: func(_ context.Context, batches []FlushBatch) []error {
			attempted <- batches[0]
			return []error{flushErr}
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
