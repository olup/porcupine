package lake

import (
	"database/sql"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/olup/porcupine/internal/event"
)

func TestImportCanonicalColumnStagingParity(t *testing.T) {
	t.Parallel()
	reference, columns := historicalTestDB(t), historicalTestDB(t)
	candidates := historicalDifferentialRows()
	events, _ := runHistoricalDifferential(t, reference, candidates, false, false)
	ordinary := nativeImportRow("project", event.NewID(), "unicode'é東京", "person").Event
	ordinary.ID = 9007199254741993
	ordinary.Imported = true
	ordinary.Properties = json.RawMessage(`{"text":"line\nquote\"backslash\\nul\u0000","number":9007199254740993}`)
	ordinary.Context = json.RawMessage(`{"é":"東京"}`)
	ordinary.MessageID = "message-é"
	ordinary.EventType = "track"
	events = append(events, ordinary)
	projections := make([]PreparedLakeProjection, len(events))
	for i, e := range events {
		e.ReceivedAt = "2026-01-01T00:00:00.123456789Z"
		e.Timestamp = "2001-01-01T01:02:03.123456789+01:00"
		p, err := PrepareLakeProjection(EventProjection{Event: EventWithMetadata(e)})
		if err != nil {
			t.Fatal(err)
		}
		projections[i] = p
	}
	for i, db := range []*sql.DB{reference, columns} {
		tx, err := db.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if i == 0 {
			err = insertCanonicalEvents(t.Context(), tx, projections)
		} else {
			err = insertImportCanonicalEvents(t.Context(), tx, projections)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	for table, order := range map[string]string{"heads": "event_id", "current_events": "id"} {
		if !reflect.DeepEqual(historicalTableRows(t, reference, table, order), historicalTableRows(t, columns, table, order)) {
			t.Fatal("typed staging changed canonical data", table)
		}
	}
}
