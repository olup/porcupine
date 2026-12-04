package query

import (
	"context"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/lake"
)

func TestCoalescingKeyIsolatesQueries(t *testing.T) {
	t.Parallel()
	const sql = "SELECT count(*) FROM events WHERE event=$event AND distinct_id=$id"
	scope := CredentialScope{1}
	params := map[string]string{"event": "checkout", "id": "someone"}
	from := time.Date(2026, 12, 4, 10, 0, 0, 1, time.UTC)
	to := from.Add(time.Hour)
	want, ok := coalescingKey(scope, "project-a", sql, params, &lake.QueryTimeRange{From: from, To: to})
	if !ok {
		t.Fatal("count query was ineligible")
	}
	zone := time.FixedZone("Different zone, same instant", 3600)
	got, ok := coalescingKey(scope, "project-a", "\t"+sql+";\r\n", map[string]string{"id": "someone", "event": "checkout"}, &lake.QueryTimeRange{From: from.In(zone), To: to.In(zone)})
	if !ok || got != want {
		t.Fatal("equivalent SQL, bindings, or time bounds produced differing keys")
	}
	for _, mutation := range []struct {
		scope   CredentialScope
		project string
		sql     string
		params  map[string]string
		window  *lake.QueryTimeRange
	}{
		{CredentialScope{2}, "project-a", sql, params, &lake.QueryTimeRange{From: from, To: to}},
		{scope, "project-b", sql, params, &lake.QueryTimeRange{From: from, To: to}},
		{scope, "project-a", sql + " AND true", params, &lake.QueryTimeRange{From: from, To: to}},
		{scope, "project-a", sql, map[string]string{"event": "signup", "id": "someone"}, &lake.QueryTimeRange{From: from, To: to}},
		{scope, "project-a", sql, params, &lake.QueryTimeRange{From: from.Add(-time.Nanosecond), To: to}},
		{scope, "project-a", sql, params, nil},
	} {
		if got, ok := coalescingKey(mutation.scope, mutation.project, mutation.sql, mutation.params, mutation.window); !ok || got == want {
			t.Fatalf("distinct read was ineligible or matched the original: %+v", mutation)
		}
	}
}

func TestSQLCoalescerCancellationKeepsNativeWorkUntilLastWaiter(t *testing.T) {
	t.Parallel()
	var coalescer sqlCoalescer
	key := sqlReadKey{scope: CredentialScope{1}, project: "project-a", sql: "SELECT count(*) FROM events"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan context.Context, 1)
	finish := make(chan struct{})
	run := func(native context.Context, _ *coalescedSQL) {
		started <- native
		<-finish
	}
	read, owner := coalescer.join(ctx, key, 1, run)
	if !owner || read == nil {
		t.Fatal("first caller did not start native work")
	}
	native := <-started
	duplicate, owner := coalescer.join(t.Context(), key, 1, run)
	if owner || duplicate != read {
		t.Fatal("second caller did not join the active query")
	}
	coalescer.finishProbe()
	cancel()
	coalescer.leave(key, read)
	if native.Err() != nil {
		t.Fatal("departing owner canceled a live follower")
	}
	coalescer.leave(key, duplicate)
	if native.Err() != context.Canceled {
		t.Fatal("the last departing waiter did not request native cancellation")
	}
	if next, _ := coalescer.join(t.Context(), key, 1, run); next != nil {
		t.Fatal("an interrupted native call freed coordinator capacity before return")
	}
	close(finish)
	<-read.done
	if next, owner := coalescer.join(t.Context(), key, 1, run); !owner || next == nil || next == read {
		t.Fatal("subsequent read did not start fresh native work")
	} else {
		<-next.done
		coalescer.leave(key, next)
	}
}
