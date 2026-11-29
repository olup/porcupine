package porcupine

import (
	"encoding/json"
	"maps"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestQueryCorrectionPreviewApplyAndUndo(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	s, _ := nativeCoreService(t)
	a, token := project(t, s)
	b, _ := project(t, s)
	_, editor := key(t, s, []string{"events:read", "events:edit"}, []string{a})
	_, reader := key(t, s, []string{"events:read"}, []string{a})
	_, writer := key(t, s, []string{"events:edit"}, []string{a})
	_, other := key(t, s, []string{"events:read", "events:edit"}, []string{b})
	const stamp = "2026-11-20T10:00:00Z"
	identityCapture(t, s, token, []map[string]any{
		{"uuid": "rename", "event": "checkout_completed", "distinct_id": "visitor", "timestamp": stamp,
			"properties": map[string]any{"plan": "starter", "sequence": json.Number("9007199254740993"), "unknown": nil}},
		{"uuid": "noop", "event": "checkout_completed", "distinct_id": "visitor", "timestamp": stamp,
			"properties": map[string]any{"billing_plan": "starter"}},
	}, 200)
	duckLakeJourneyDrain(t, s)
	projectPath := "/api/v1/projects/" + a
	path := projectPath + "/event-corrections"
	previewBody := map[string]any{
		"where": "event = $event", "parameters": map[string]string{"event": "checkout_completed"},
		"properties_sql": "CASE WHEN json_exists(properties, '$.plan') THEN json_merge_patch(properties, json_object('billing_plan', json_extract(properties, '$.plan'), 'plan', NULL)) ELSE properties END",
		"time_range":     map[string]string{"from": "2026-11-20T00:00:00Z", "to": "2026-11-21T00:00:00Z"},
		"dry_run":        true, "include_rollback": true,
	}
	for _, token := range []string{reader, writer, other} {
		request(t, s, "POST", path, token, queryDeleteJSON(t, previewBody), 403)
	}
	noObject := maps.Clone(previewBody)
	noObject["properties_sql"] = "CAST('[]' AS JSON)"
	request(t, s, "POST", path, editor, queryDeleteJSON(t, noObject), 422)

	server := httptest.NewServer(s.Handler())
	t.Cleanup(server.Close)
	ctx, session := mcpTestSession(t, server.URL, editor, "")
	mcpTestTool(t, ctx, session, "porcupine_docs", mcpDocsInput{OperationID: "edit-events"}, false)
	mcpTestTool(t, ctx, session, "porcupine_docs", mcpDocsInput{OperationID: "undo-event-correction"}, false)
	preview := mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "edit-events", Path: map[string]string{"id": a}, Body: previewBody}, 200)
	assertQueryDeletion(t, preview, a, "preview", 1, 0)
	checkoutSample := preview["sample"].([]any)[0].(map[string]any)
	if checkoutSample["uuid"] != "rename" || checkoutSample["before"].(map[string]any)["plan"] != "starter" || checkoutSample["after"].(map[string]any)["billing_plan"] != "starter" {
		t.Fatalf("incorrect before/after preview: %v", checkoutSample)
	}
	assertRollback := func(p map[string]any) []any {
		t.Helper()
		rollback := p["rollback"].([]any)
		raw := rollback[0].(map[string]any)["properties_json"].(string)
		if !strings.Contains(raw, `"sequence":9007199254740993`) || !strings.Contains(raw, `"unknown":null`) {
			t.Fatalf("rollback lost property content: %s", raw)
		}
		return rollback
	}
	assertRollback(preview)

	// Change one row without changing how many events the predicate selects.
	request(t, s, "PATCH", projectPath+"/events/rename", editor, `{"expected_revision":"0","idempotency_key":"before-confirm","snapshot":{"event":"checkout_completed","distinct_id":"visitor","timestamp":"2026-11-20T10:00:00Z","properties":{"plan":"pro","sequence":9007199254740993,"unknown":null}}}`, 202)
	duckLakeJourneyDrain(t, s)
	confirm := maps.Clone(previewBody)
	delete(confirm, "dry_run")
	delete(confirm, "include_rollback")
	confirm["preview_digest"], confirm["idempotency_key"] = preview["preview_digest"], "rename-plan"
	request(t, s, "POST", path, editor, queryDeleteJSON(t, confirm), 409)
	if n := mutationCount(t, s, "mutation_outbox"); n != 0 {
		t.Fatalf("stale preview enqueued %d mutations", n)
	}
	preview = request(t, s, "POST", path, editor, queryDeleteJSON(t, previewBody), 200)
	rollback := assertRollback(preview)
	confirm["preview_digest"] = preview["preview_digest"]
	accepted := mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "edit-events", Path: map[string]string{"id": a}, Body: confirm}, 202)
	assertQueryDeletion(t, accepted, a, "pending", 1, 0)
	id := accepted["mutation_id"].(string)
	assertQueryDeletion(t, request(t, s, "GET", path+"/"+id, reader, "", 200), a, "pending", 1, 0)
	request(t, s, "GET", "/api/v1/projects/"+b+"/event-corrections/"+id, other, "", 404)
	request(t, s, "GET", projectPath+"/event-deletions/"+id, reader, "", 404)
	pending := request(t, s, "GET", projectPath+"/events/rename", reader, "", 200)
	if pending["pending"] != true || pending["event"].(map[string]any)["timestamp"] != stamp {
		t.Fatalf("pending event metadata mismatch: %v", pending)
	}

	assertSQL := func(want, absent string) {
		t.Helper()
		rows := duckLakeJourneyQuery(t, s, a, reader, "SELECT json_extract_string(properties, '$.billing_plan') AS billing_plan, json_extract_string(properties, '$.plan') AS plan, json_extract_string(properties, '$.sequence') AS seq FROM events WHERE uuid = 'rename'", nil)
		row := rows[0].(map[string]any)
		if row[want] != "pro" || row[absent] != nil || row["seq"] != "9007199254740993" {
			t.Fatalf("wrong properties after delivery: %v", row)
		}
	}
	duckLakeJourneyDrain(t, s)
	assertSQL("billing_plan", "plan")
	status := request(t, s, "GET", path+"/"+id, reader, "", 200)
	assertQueryDeletion(t, status, a, "applied", 1, 1)
	changes := status["changes"].([]any)
	if len(changes) != 1 || changes[0].(map[string]any)["uuid"] != "rename" {
		t.Fatalf("incorrect affected events: %v", status)
	}
	if again := request(t, s, "POST", path, editor, queryDeleteJSON(t, confirm), 202); again["mutation_id"] != id {
		t.Fatalf("confirm replay got a different job: %v", again)
	}
	undoPath := path + "/" + id + "/undo"
	badRollback := `{"idempotency_key":"undo-rename","rollback":[{"uuid":"rename","properties_json":"{}"}]}`
	request(t, s, "POST", undoPath, editor, badRollback, 409)
	undoBody := map[string]any{"idempotency_key": "undo-rename", "rollback": rollback}
	request(t, s, "POST", undoPath, reader, queryDeleteJSON(t, undoBody), 403)
	undo := mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "undo-event-correction", Path: map[string]string{"id": a, "mutation_id": id}, Body: undoBody}, 202)
	duckLakeJourneyDrain(t, s)
	assertSQL("plan", "billing_plan")
	if replay := request(t, s, "POST", undoPath, editor, queryDeleteJSON(t, undoBody), 202); replay["mutation_id"] != undo["mutation_id"] {
		t.Fatalf("undo replay got a different job: %v", replay)
	}
	undoBody["idempotency_key"] = "undo-stale"
	request(t, s, "POST", undoPath, editor, queryDeleteJSON(t, undoBody), 409)
}
