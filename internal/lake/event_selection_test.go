package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/nativequery"
)

func TestEventDeletionPredicateParsing(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(t.Context(), `CREATE VIEW events AS SELECT 'keep; --' AS uuid, 0::UBIGINT AS revision,
 9007199254740993::BIGINT AS id, '2026-01-01T00:00:00Z' AS received_at, 0::UTINYINT AS is_imported`)
	if err != nil {
		t.Fatal(err)
	}
	predicate := "/* ordinary comment */ uuid=$uuid AND id=9007199254740993 AND uuid IN (SELECT uuid FROM events) -- trailing comment"
	canonical, args, statement, err := nativequery.PrepareEventSelection(t.Context(), db, predicate, map[string]string{"uuid": "keep; --"})
	if err != nil {
		t.Fatal(err)
	}
	if !statement.UsesEvents() || !statement.HasParameter("uuid") {
		t.Fatal("selection lost its project source or parameter")
	}
	var uuid, received string
	var revision uint64
	var id int64
	var imported uint8
	if err := db.QueryRowContext(t.Context(), canonical, args...).Scan(&uuid, &revision, &id, &received, &imported); err != nil {
		t.Fatal(err)
	}
	if uuid != "keep; --" || id != 9007199254740993 {
		t.Fatalf("unexpected match %q / %d", uuid, id)
	}
	for _, bad := range []string{
		"true;", "true; SELECT false", "true) OR (false", "true) --", "true /*", "true, false",
		"true AS predicate", "true FROM events", "true ORDER BY uuid", "true LIMIT 0",
		"EXISTS (SELECT uuid FROM other.events)", "EXISTS (SELECT uuid FROM lake.current_events)", "identity_snapshot IS NULL", "current_setting('threads') IS NULL",
	} {
		_, _, _, err := nativequery.PrepareEventSelection(t.Context(), db, bad, nil)
		var policyErr *nativequery.Error
		if !errors.As(err, &policyErr) {
			t.Errorf("predicate %q returned %v, want a policy error", bad, err)
		}
	}
}

func TestEventCorrectionSelection(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(t.Context(), `
CREATE VIEW _pc_events_core AS
 SELECT * FROM (VALUES
 ('inside', 18446744073709551615::UBIGINT, 'checkout; --', make_timestamptz(10), '{"old":9007199254740993,"remove":true}'),
 ('outside', 1::UBIGINT, 'checkout; --', make_timestamptz(20), '{"old":1}'),
 ('unmatched', 0::UBIGINT, 'other', make_timestamptz(10), '{"old":2}')
 ) AS entries(uuid, revision, event, event_time, properties);
CREATE VIEW events AS SELECT *, 'fixture-person' AS person_id FROM _pc_events_core;
`)
	if err != nil {
		t.Fatal(err)
	}
	lease := func(_ context.Context, project string) (*ProjectLake, func(), error) {
		if project != "test-project" {
			t.Fatalf("unexpected lease project %q", project)
		}
		return &ProjectLake{DB: db}, func() {}, nil
	}
	predicate := "event=$campaign AND json_exists(properties, '$.old') -- predicate comment"
	expression := "json_merge_patch(properties::JSON, json_object('remove', NULL, 'campaign', $campaign, 'label', $label, 'person', person_id)) -- expression comment"
	parameters := map[string]string{"campaign": "checkout; --", "label": "'quoted'"}
	limits := DefaultQueryExecutionLimits()
	limits.EventSelection = &EventSelectionLimits{MaxMatches: 1, PropertiesSQL: &expression}
	limits.TimeRange = &QueryTimeRange{From: time.UnixMicro(10), To: time.UnixMicro(20)}
	result, err := queryProject(t.Context(), attachedProjectLease(lease), "test-project", predicate, parameters, limits)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Data) != 1 || len(result.Data[0]) != 3 {
		t.Fatalf("unexpected result %+v", result)
	}
	for key, want := range map[string]string{
		"uuid":     `"inside"`,
		"revision": `"18446744073709551615"`,
	} {
		if got := string(result.Data[0][key]); got != want {
			t.Errorf("%s = %s, want %s", key, got, want)
		}
	}
	var properties map[string]json.RawMessage
	if err := json.Unmarshal(result.Data[0]["new_properties"], &properties); err != nil || len(properties) != 4 {
		t.Fatalf("unexpected new_properties %s", result.Data[0]["new_properties"])
	}
	for key, want := range map[string]string{
		"old":      `9007199254740993`,
		"campaign": `"checkout; --"`,
		"label":    `"'quoted'"`,
		"person":   `"fixture-person"`,
	} {
		if got := string(properties[key]); got != want {
			t.Errorf("new_properties.%s = %s, want %s", key, got, want)
		}
	}
	limits.TimeRange = nil
	_, err = queryProject(t.Context(), attachedProjectLease(lease), "test-project", predicate, parameters, limits)
	var failure *apierr.Error
	if !errors.As(err, &failure) || failure.GetStatus() != 422 || failure.Code != "event_correction_match_limit" {
		t.Fatalf("got %v, want event_correction_match_limit", err)
	}
	_, err = queryProject(t.Context(), attachedProjectLease(lease), "test-project", "new_properties IS NOT NULL", parameters, limits)
	if !errors.As(err, &failure) || failure.Code != "unknown_column" {
		t.Fatalf("got %v, want unknown_column for the correction output alias", err)
	}
}

func TestEventCorrectionExpressionsApplyReadPolicy(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, tt := range []struct {
		name, where, propertiesSQL, code string
	}{
		{"second projection", "TRUE", "properties, FALSE", "invalid_properties_sql"},
		{"projection alias", "TRUE", "properties AS extra", "invalid_properties_sql"},
		{"predicate alias", "TRUE AS extra", "properties", "invalid_predicate"},
		{"clause in projection", "TRUE", "properties FROM events ORDER BY uuid", "invalid_sql"},
		{"unbalanced expressions", "TRUE)", "coalesce(properties", "invalid_sql"},
		{"unbalanced comments", "TRUE /*", "*/ properties", "invalid_sql"},
		{"foreign source", "TRUE", "(SELECT properties FROM other.events)", "unsupported_sql"},
		{"internal column", "TRUE", "json_object('other', original_snapshot)", "unsupported_sql"},
		{"unapproved function", "TRUE", "current_setting('threads')", "unsupported_function"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, _, _, err := nativequery.PrepareEventCorrectionSelection(t.Context(), db, tt.where, tt.propertiesSQL, nil)
			var failure *nativequery.Error
			if !errors.As(err, &failure) || failure.Code != tt.code {
				t.Fatalf("got %v, want %s", err, tt.code)
			}
		})
	}
}
