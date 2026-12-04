package importer

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestHistoricalAdaptersKeepOriginalTimeAndSourceIdentity(t *testing.T) {
	t.Parallel()
	inputs := map[string]string{
		"native":  `{"type":"track","message_id":"stable","name":"stock_updated","timestamp":"2020-01-01T23:15:00.123456789-02:00","properties":{"quantity":9007199254740993,"token":"business"}}`,
		"segment": `{"type":"track","messageId":"stable","event":"stock_updated","userId":"actor","timestamp":"2020-01-01T23:15:00.123456789-02:00","originalTimestamp":"2020-01-01T22:00:00Z","sentAt":"2020-01-02T02:00:00Z","properties":{"quantity":9007199254740993,"token":"business"}}`,
		"posthog": `{"uuid":"stable","event":"stock_updated","distinct_id":"actor","timestamp":"2020-01-01T23:15:00.123456789-02:00","properties":{"quantity":9007199254740993,"token":"credential"}}`,
	}
	for format, raw := range inputs {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			row, err := ParseRow([]byte(raw), "events", format)
			if err != nil {
				t.Fatal(err)
			}
			if row.Event.UUID != "stable" || row.Event.Timestamp != "2020-01-02T01:15:00.123456789Z" || row.Event.Event != "stock_updated" {
				t.Fatal(row.Event)
			}
			var props map[string]any
			d := json.NewDecoder(strings.NewReader(string(row.Event.Properties)))
			d.UseNumber()
			if err := d.Decode(&props); err != nil {
				t.Fatal(err)
			}
			if props["quantity"] != json.Number("9007199254740993") {
				t.Fatal(props)
			}
			if format == "posthog" {
				if _, ok := props["token"]; ok {
					t.Fatal("imported a PostHog credential")
				}
			} else if props["token"] != "business" {
				t.Fatal("business property lost", props)
			}
			if format == "native" && row.Event.DistinctID != "" {
				t.Fatal("invented an actor")
			}
		})
	}
}

func TestHistoricalRowsRequireDatesIDsAndUnambiguousFields(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"native", "segment", "posthog"} {
		for _, raw := range []string{`{}`, `{"type":"track","name":"v","event":"v","uuid":"id","message_id":"id","messageId":"id","distinct_id":"u","userId":"u"}`, `{"uuid":"a","uuid":"b","event":"v","distinct_id":"u","timestamp":"2020-01-01T00:00:00Z"}`} {
			if _, err := ParseRow([]byte(raw), "events", format); !errors.Is(err, ErrRow) {
				t.Fatal(format, raw, err)
			}
		}
	}
}
