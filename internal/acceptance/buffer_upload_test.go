package acceptance

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
)

func TestGroupedFlushUploadTimeoutKeepsBoundedJournalAdmission(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "worker.sqlite")
	synctest.Test(t, func(t *testing.T) {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.ExecContext(t.Context(), `CREATE TABLE requests (
			seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, batch_id TEXT,
			admitted_at INTEGER NOT NULL, payload BLOB NOT NULL)`); err != nil {
			t.Fatal(err)
		}

		config := testBufferConfig()
		config.FlushInterval = 30 * time.Second
		config.RetryMin = 10 * time.Millisecond
		later := testBufferBatch("slow", 1)
		later.Events[0].Event.MessageID = "after-timeout"
		config.ProjectMaxBytes = 2*bufferedInputBytes(testBufferBatch("slow", 1).Events[0]) + bufferedInputBytes(later.Events[0])
		config.FlushBytes = config.ProjectMaxBytes
		calls := make(chan []FlushBatch, 8)
		attempts := 0
		config.FlushGroup = &FlushGroupConfig{
			MaxProjects: 4, MaxBytes: config.MaxBytes, MaxDuration: time.Second,
			Writer: func(_ context.Context, batches []FlushBatch) []error {
				attempts++
				calls <- batches
				results := make([]error, len(batches))
				for i, batch := range batches {
					switch {
					case batch.ProjectID == "slow" && attempts <= 2:
						results[i] = errors.Join(ErrFlushUploadTimeout, context.DeadlineExceeded)
					case batch.ProjectID == "uncertain" && attempts == 1:
						results[i] = context.DeadlineExceeded
					}
				}
				return results
			},
		}
		b, err := NewJournalBuffer(t.Context(), t.Context(), config, unexpectedSingleFlush(t), nil, nil, db, func() error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		acceptGroupedTestBatch(t, b, "healthy", 1)
		acceptGroupedTestBatch(t, b, "slow", 1)
		acceptGroupedTestBatch(t, b, "slow", 1)
		acceptGroupedTestBatch(t, b, "uncertain", 1)

		next := func() []FlushBatch {
			t.Helper()
			synctest.Wait()
			select {
			case batches := <-calls:
				return batches
			default:
				t.Fatal("expected a grouped departure")
				return nil
			}
		}
		time.Sleep(config.FlushInterval)
		first := next()
		if len(first) != 3 || first[0].ProjectID != "healthy" || first[1].ProjectID != "slow" || first[2].ProjectID != "uncertain" {
			t.Fatalf("unexpected first departure: %v", first)
		}
		if _, err := b.Accept(t.Context(), testBufferBatch("uncertain", 1), Peer{}, false); err == nil || err.Error() != "project buffer is retrying a flush" {
			t.Fatalf("ambiguous failure must block admission: %v", err)
		}

		result, err := b.Accept(t.Context(), later, Peer{}, true)
		ack, ok := result.(BufferedResult)
		if err != nil || !ok || !ack.Journaled || len(ack.Receipts) != 1 || ack.Receipts[0].MessageID != "after-timeout" {
			t.Fatalf("admission after timed-out upload: result=%+v err=%v", result, err)
		}
		if _, err := b.Accept(t.Context(), later, Peer{}, false); err == nil || err.Error() != "buffer is full" {
			t.Fatalf("retrying batch and follow-up must share the project limit: %v", err)
		}

		rows, err := db.QueryContext(t.Context(), `SELECT batch_id FROM requests WHERE project_id='slow' ORDER BY seq`)
		if err != nil {
			t.Fatal(err)
		}
		var ids []sql.NullString
		for rows.Next() {
			var id sql.NullString
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		sealed := sql.NullString{String: first[1].ID, Valid: true}
		if want := []sql.NullString{sealed, sealed, {}}; !reflect.DeepEqual(ids, want) {
			t.Fatalf("journal batch IDs = %v, want %v", ids, want)
		}

		for i, delay := range []time.Duration{config.RetryMin, 2 * config.RetryMin} {
			time.Sleep(delay - time.Nanosecond)
			synctest.Wait()
			if len(calls) != 0 {
				t.Fatal("upload retried before its backoff elapsed")
			}
			time.Sleep(time.Nanosecond)
			retry := next()
			if len(retry) != 2-i || !reflect.DeepEqual(retry[0], first[1]) {
				t.Fatalf("upload retry changed the sealed batch: %v", retry)
			}
			if i == 0 && !reflect.DeepEqual(retry[1], first[2]) {
				t.Fatalf("ready peer did not board the retry departure: %v", retry)
			}
		}

		if err := b.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		followup := next()
		if len(followup) != 1 || followup[0].ProjectID != "slow" || followup[0].ID == first[1].ID ||
			len(followup[0].Events) != 1 || followup[0].Events[0].Input.Event.MessageID != "after-timeout" {
			t.Fatalf("sealed batch retry did not preserve the later journaled request: %v", followup)
		}
	})
}
