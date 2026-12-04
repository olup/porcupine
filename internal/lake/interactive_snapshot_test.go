package lake

import (
	"crypto/sha256"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestInteractiveSnapshotDigest(t *testing.T) {
	t.Parallel()
	snapshot := InteractiveSnapshot{catalog: "catalog-a", stream: "stream-a", version: 0}
	if !snapshot.Valid() || (InteractiveSnapshot{}).Valid() {
		t.Fatal("snapshot zero must be distinguished from absent proof")
	}
	for _, changed := range []InteractiveSnapshot{
		{catalog: "catalog-b", stream: snapshot.stream, version: snapshot.version},
		{catalog: snapshot.catalog, stream: "stream-b", version: snapshot.version},
		{catalog: snapshot.catalog, stream: snapshot.stream, version: 1},
	} {
		if changed.Digest() == snapshot.Digest() {
			t.Errorf("distinct exact snapshot %v matched", changed)
		}
	}
}

func BenchmarkInteractiveSnapshotDigest(b *testing.B) {
	snapshot := InteractiveSnapshot{catalog: SharedNativeCatalogID("source", "project"), stream: "0194f200-b1d8-7000-a590-153d54f629fe", version: 42}
	b.ReportAllocs()
	for b.Loop() {
		snapshot.Digest()
	}
}

func TestInteractiveCanonicalSQLDigest(t *testing.T) {
	t.Parallel()
	for _, canonical := range []string{"", "SELECT count(*) FROM events", strings.Repeat("x", 1025)} {
		if got, want := interactiveCanonicalSQLDigest(canonical), sha256.Sum256([]byte(canonical)); got != want {
			t.Errorf("canonical SQL digest for %d bytes = %x, want %x", len(canonical), got, want)
		}
	}
}

func BenchmarkInteractiveCanonicalSQLDigest(b *testing.B) {
	const canonical = "SELECT count(*) FROM events WHERE event = $event"
	b.ReportAllocs()
	for b.Loop() {
		interactiveCanonicalSQLDigest(canonical)
	}
}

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
	read, err := reader.QueryWithInteractiveSnapshot(ctx, key.ProjectID, query, nil, limits)
	if err != nil || read.Snapshot != after || read.Result.Rows != 1 || string(read.Result.Data[0]["total"]) != `"2"` {
		t.Fatalf("fresh transaction did not see the commit: %+v %v", read, err)
	}
	if read.CanonicalSQLDigest == ([sha256.Size]byte{}) {
		t.Fatal("successful pinned query did not produce canonical SQL identity")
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
