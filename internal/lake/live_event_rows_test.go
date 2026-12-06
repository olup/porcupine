package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

func TestDuckLakeLiveEventRowsMatchJSON(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := openLakeStorageTest(t, t.TempDir(), 1)
	const project = "live-event-rows"
	p, release, err := store.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `CALL ducklake_set_option('lake','data_inlining_row_limit','0')`); err != nil {
		t.Fatal(err)
	}

	events := make([]PreparedLakeProjection, duckdb.GetDataChunkCapacity()+1)
	for i := range events {
		projection := lakeStorageProjection(t, project, fmt.Sprintf("uuid-%06d", i), 9007199254740993+int64(i))
		switch i {
		case 0:
			projection.Event.Event = "quoted 'value' with \\ and é"
			projection.DistinctID = "anonymous\x00suffix"
			projection.Properties = json.RawMessage(`  { "value":"<é>&\u0000", "number":9007199254740993 }  `)
			projection.Context = json.RawMessage(`{ "browser": { "name": "<é>&" } }`)
			projection.SourceID, projection.MessageID, projection.EventType = "segment", "message-0", "track"
			projection.Timestamp = "1969-12-31T22:29:59.999999999-01:30"
			projection.ReceivedAt = "2026-11-17T14:00:01.123456789+02:00"
		case 1:
			projection.Event.Event = "$identify"
			projection.Properties = json.RawMessage(`{}`)
			projection.IdentitySnapshot = `{"version":"1","identified_id":"person"}`
		case 2:
			projection.Event.Event = "invalid-utf8-\xff\xfe"
			projection.Properties = json.RawMessage("{\"value\":\"\xff\xfe\"}")
			projection.Imported = true
		case 3:
			projection.Timestamp = "0000-01-01T00:00:00.987654321+00:01"
		case 4:
			projection.Timestamp = "9999-12-31T23:59:59.987654321-00:01"
		}
		events[i], err = PrepareLakeProjection(projection)
		if err != nil {
			t.Fatal(err)
		}
	}

	read := func(r nativeTableReader) map[string][]string {
		t.Helper()
		result := make(map[string][]string)
		for _, table := range []string{"lake.heads", "lake.current_events", "events", "_pc_events_core"} {
			rows, err := r.QueryContext(ctx, `SELECT to_json(r)::VARCHAR FROM `+table+` AS r ORDER BY uuid`)
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var row string
				if err := rows.Scan(&row); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				result[table] = append(result[table], row)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	assertStageRemoved := func() {
		t.Helper()
		var exists bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM duckdb_tables() WHERE temporary AND table_name='_pc_incoming')`).Scan(&exists); err != nil || exists {
			t.Fatalf("event staging table remains: exists=%t, err=%v", exists, err)
		}
	}

	baseline, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Rollback()
	if err := insertCanonicalEvents(ctx, baseline, events); err != nil {
		t.Fatal(err)
	}
	want := read(baseline)
	if len(want["lake.heads"]) != len(events) || len(want["events"]) != len(events)-1 {
		t.Fatal("baseline is missing event rows or retained an internal identity control in the public view")
	}
	if err := baseline.Rollback(); err != nil {
		t.Fatal(err)
	}

	for _, commit := range []bool{false, true} {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := insertLiveEventRows(ctx, conn, tx, events); err != nil {
			t.Fatal(err)
		}
		actual := read(tx)
		for table, expected := range want {
			if got := actual[table]; !slices.Equal(got, expected) {
				t.Errorf("%s typed rows differ from JSON: got %d rows with first %q, want %d with first %q", table, len(got), got[:min(3, len(got))], len(expected), expected[:min(3, len(expected))])
			}
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if got := read(conn); len(got) != 0 {
				t.Fatal("rolled back insert retained rows")
			}
		}
		assertStageRemoved()
	}
	committed := read(conn)
	for table, expected := range want {
		if !slices.Equal(committed[table], expected) {
			t.Errorf("committed %s rows differ from the JSON baseline", table)
		}
	}
}

func insertCanonicalEvents(ctx context.Context, tx *sql.Tx, events []PreparedLakeProjection) error {
	if len(events) == 0 {
		return nil
	}
	rows := make([]lakeProjectionRow, 0, len(events))
	for _, prepared := range events {
		e := prepared.projection.Event
		rows = append(rows, lakeProjectionRow{UUID: e.UUID, ID: e.ID, ProjectID: e.ProjectID, Event: e.Event, DistinctID: e.DistinctID, Properties: string(e.Properties), Timestamp: e.Timestamp, TimestampMS: prepared.timestamp.UnixMilli(), EventTime: prepared.timestamp.Format(time.RFC3339Nano), ReceivedAt: e.ReceivedAt, ReceivedAtMS: prepared.received.UnixMilli(), SourceID: e.SourceID, MessageID: e.MessageID, EventType: e.EventType, Context: string(e.Context), Imported: boolToUint8(e.Imported), Identity: e.IdentitySnapshot})
	}
	encoded, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, lakeStageProjections, string(encoded)); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, insertCanonicalEventRows)
	return err
}
