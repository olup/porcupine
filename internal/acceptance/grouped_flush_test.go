package acceptance

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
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
				var calls [][]string
				c.FlushGroup = &FlushGroupConfig{
					MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
					Writer: func(ctx context.Context, batches []FlushBatch) []error {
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
				for _, project := range []string{"z", "b", "c", "a", "y"} {
					acceptGroupedTestBatch(t, b, project, 1)
					time.Sleep(time.Nanosecond)
				}
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
				want := [][]string{{"b", "z"}, {"a", "c"}, {"y"}}
				if !slices.EqualFunc(calls, want, slices.Equal[[]string]) {
					t.Fatalf("group calls %v, want %v", calls, want)
				}
			})
		})
	}
}

func TestGroupedFlushThresholdsUseAnAvailableSlot(t *testing.T) {
	t.Parallel()
	for _, limit := range []string{"events", "bytes"} {
		t.Run(limit, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				type call struct {
					batches []FlushBatch
					finish  chan struct{}
				}
				calls := make(chan call, 2)
				c := testBufferConfig()
				c.MaxFlushes = 2
				c.FlushInterval = time.Minute
				if limit == "events" {
					c.ProjectMaxEvents = 6
				} else {
					c.FlushBytes = 2 * bufferedInputBytes(testBufferBatch("c", 1).Events[0])
				}
				c.FlushGroup = &FlushGroupConfig{
					MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
					Writer: func(ctx context.Context, batches []FlushBatch) []error {
						finish := make(chan struct{})
						calls <- call{batches, finish}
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
				if len(group.batches) != 2 {
					t.Fatalf("age trigger grouped %d projects", len(group.batches))
				}
				acceptGroupedTestBatch(t, b, "c", 2)
				synctest.Wait()
				if len(calls) != 1 || b.Snapshot().Inflight != 3 {
					t.Fatal("threshold-triggered project did not flush while the age group was in flight")
				}
				single := <-calls
				if len(single.batches) != 1 || single.batches[0].ProjectID != "c" || len(single.batches[0].Events) != 2 {
					t.Fatalf("unexpected threshold call %v", single.batches)
				}
				close(single.finish)
				close(group.finish)
				if err := b.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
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

func TestGroupedFlushUploadTimeoutRetriesSealedJournalBatch(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "worker.sqlite")
	synctest.Test(t, func(t *testing.T) {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), `CREATE TABLE requests (
			seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, batch_id TEXT,
			admitted_at INTEGER NOT NULL, payload BLOB NOT NULL)`); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		c := testBufferConfig()
		c.FlushInterval = 30 * time.Second
		c.RetryMin = 10 * time.Millisecond
		calls := make(chan []FlushBatch, 8)
		var uploadAttempts, otherAttempts atomic.Int32
		c.FlushGroup = &FlushGroupConfig{
			MaxProjects: 4, MaxBytes: c.MaxBytes, MaxDuration: time.Second,
			Writer: func(_ context.Context, batches []FlushBatch) []error {
				calls <- slices.Clone(batches)
				results := make([]error, len(batches))
				for i, batch := range batches {
					switch batch.ProjectID {
					case "upload":
						if uploadAttempts.Add(1) <= 2 {
							results[i] = errors.Join(ErrFlushUploadTimeout, context.DeadlineExceeded)
						}
					case "other":
						if otherAttempts.Add(1) == 1 {
							results[i] = context.DeadlineExceeded
						}
					}
				}
				return results
			},
		}
		b, err := NewJournalBuffer(t.Context(), t.Context(), c, unexpectedSingleFlush(t), nil, nil, db, func() {})
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		acceptGroupedTestBatch(t, b, "other", 1)
		acceptGroupedTestBatch(t, b, "upload", 1)
		assertBlocked := func(project string) {
			t.Helper()
			_, err := b.Accept(t.Context(), testBufferBatch(project, 1), Peer{}, false)
			var failure *Failure
			if !errors.As(err, &failure) || !failure.Retry || !failure.Pressure {
				t.Fatalf("%s admission during failed flush: %v", project, err)
			}
		}
		synctest.Wait()
		if len(calls) != 0 {
			t.Fatal("initial batch flushed before the age tick")
		}
		time.Sleep(c.FlushInterval)
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("first tick started %d cycles, want 1", len(calls))
		}
		first := <-calls
		if len(first) != 2 || first[0].ProjectID != "other" || first[1].ProjectID != "upload" {
			t.Fatalf("unexpected first cycle: %v", first)
		}
		for _, backoff := range []time.Duration{c.RetryMin, 2 * c.RetryMin} {
			assertBlocked("upload")
			time.Sleep(backoff - time.Nanosecond)
			synctest.Wait()
			if len(calls) != 0 {
				t.Fatal("retry started before the backoff elapsed")
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if len(calls) != 1 {
				t.Fatalf("backoff elapsed with %d retries, want 1", len(calls))
			}
			if retry := <-calls; len(retry) != 1 || !reflect.DeepEqual(retry[0], first[1]) {
				t.Fatalf("upload retry changed the sealed batch: %v", retry)
			}
		}
		assertBlocked("other")
		acceptGroupedTestBatch(t, b, "upload", 1)
		time.Sleep(c.FlushInterval - 3*c.RetryMin)
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("next tick started %d cycles, want 1", len(calls))
		}
		if next := <-calls; len(next) != 2 || !reflect.DeepEqual(next[0], first[0]) || next[1].ID == first[1].ID {
			t.Fatalf("next tick did not retry the ordinary failure and flush the newly admitted batch: %v", next)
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
