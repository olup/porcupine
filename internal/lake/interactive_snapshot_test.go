package lake

import (
	"database/sql"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestDuckLakeS3SharedPostgresInteractiveSnapshotPinsRowsAcrossCommit(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, cold, config := sharedNativeStores(t)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "pinned-read"}
	seedHostedListEvents(t, ctx, writer, key)
	reader, err := NewHostedReader(cold)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := reader.scope(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	before, err := reader.CurrentInteractiveSnapshot(ctx, key.ProjectID)
	if err != nil || !before.Valid() {
		t.Fatal("cannot observe current version", err)
	}
	write, release, err := writer.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	const query = `SELECT count(*) AS total FROM events`
	limits := DefaultQueryExecutionLimits()
	limits.Timeout = 10 * time.Second
	var after InteractiveSnapshot
	result, err := queryProjectWithSnapshot(ctx, reader.lease, key.ProjectID, query, nil, limits,
		&interactiveSnapshotProbe{scope: scope, publish: func(pinned InteractiveSnapshot) {
			if pinned != before {
				t.Fatalf("native transaction pinned %+v, want %+v", pinned, before)
			}
			if _, err := write.DB.ExecContext(ctx, `DELETE FROM lake.current_events WHERE id=20`); err != nil {
				t.Fatal("commit on the writer after the reader pinned", err)
			}
			after, err = reader.CurrentInteractiveSnapshot(ctx, key.ProjectID)
			if err != nil || !after.Valid() || after.version <= before.version {
				t.Fatal("new reader did not observe the intervening commit", after, err)
			}
		}})
	if err != nil || result.Rows != 1 || string(result.Data[0]["total"]) != `"3"` {
		t.Fatalf("older transaction read the wrong version: %+v %v", result, err)
	}
	result, pinned, err := reader.QueryWithInteractiveSnapshot(ctx, key.ProjectID, query, nil, limits)
	if err != nil || pinned != after || result.Rows != 1 || string(result.Data[0]["total"]) != `"2"` {
		t.Fatalf("fresh transaction did not see the commit: %+v %+v %v", result, pinned, err)
	}
}

func TestInteractiveSnapshotShareableSQLPolicy(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, testcase := range []struct {
		sql       string
		shareable bool
	}{
		{`SELECT count(*) AS total FROM events`, true},
		{`SELECT count(DISTINCT person_id), count(*) FILTER (WHERE event=$event) FROM events`, true},
		{`SELECT count(*) FROM events WHERE event=lower($event)`, true},
		{`SELECT count(*) FROM events WHERE event_time<now()`, false},
		{`SELECT count(*) FROM events WHERE event_time<current_timestamp`, false},
		{`SELECT count(*) FROM events WHERE event_time<CAST('now' AS TIMESTAMPTZ)`, false},
		{`SELECT count(*) FROM events WHERE event_time<$now`, false},
		{`SELECT count(*) FROM events WHERE event_time<'now'`, false},
		{`SELECT count(*) FROM events WHERE event_time<TIMESTAMPTZ 'now'`, false},
		{`SELECT count(*) FROM events AS renamed(id, uid, project, ev)`, false},
		{`SELECT count(*) FROM events WHERE event='checkout' AND id>17`, true},
		{`SELECT count(*) FROM events GROUP BY event`, false},
		{`SELECT count(*) FROM events GROUP BY GROUPING SETS ((),(event))`, false},
		{`SELECT count(*) FROM events UNION ALL SELECT count(*) FROM events`, false},
		{`SELECT count(*) FROM events WHERE id=(SELECT id FROM events LIMIT 1)`, false},
		{`SELECT count(*), any_value(event) FROM events`, false},
		{`SELECT count(*) OVER () FROM events`, false},
		{`SELECT count(*) FROM events WHERE event_time<age(event_time)`, false},
		{`SELECT uuid FROM events LIMIT 1`, false},
	} {
		statement, err := nativequery.Inspect(t.Context(), db, testcase.sql)
		if err != nil {
			t.Errorf("inspect %q: %v", testcase.sql, err)
		} else if statement.Shareable() != testcase.shareable {
			t.Errorf("shareable=%t for %q, want %t", statement.Shareable(), testcase.sql, testcase.shareable)
		}
	}
}
