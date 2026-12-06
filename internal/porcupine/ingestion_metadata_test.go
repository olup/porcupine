package porcupine

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/acceptance"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func normalizedCapture(t *testing.T, s *Service, token string, batch eventBatch, status int) map[string]any {
	t.Helper()
	r := httptest.NewRequest("POST", "/ingest/v1/events", nil)
	w := httptest.NewRecorder()
	s.captureNormalized(w, r, eventInput{APIKey: token}, batch)
	if w.Code != status {
		t.Fatalf("normalized capture got %d want %d: %s", w.Code, status, w.Body.String())
	}
	var result map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func normalizedTrack(protocol, message string) eventInput {
	return eventInput{Event: "purchase", DistinctID: "actor", Properties: map[string]any{"token": "business", "distinct_id": "business-distinct", "cookieless": "business-marker"}, ingestion: &ingestfmt.Metadata{Protocol: protocol, MessageID: message, EventType: "track", Context: json.RawMessage(`{"large":9007199254740993,"page":{"url":"https://example.test/checkout"}}`)}}
}

func receiptFrom(t *testing.T, result map[string]any, index int) map[string]any {
	t.Helper()
	return result["receipts"].([]any)[index].(map[string]any)
}

func sourceKey(t *testing.T, s *Service, projectID, source string, permissions ...string) string {
	t.Helper()
	body := sourceCredentialBody("test key", source, permissions, []string{projectID})
	result := request(t, s, "POST", "/api/v1/access-keys", adminToken, body, 201)
	return result["token"].(string)
}

func TestNormalizedCaptureSourceNamespacesAndLegacyUUIDs(t *testing.T) {
	t.Parallel()
	s := service(t, 100)
	projectID, _ := project(t, s)
	token := sourceKey(t, s, projectID, "checkout", "events:write")
	first := normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "shared-message")}, 200)
	receipt := receiptFrom(t, first, 0)
	uuid, id := receipt["uuid"].(string), receipt["event_id"].(string)
	if len(uuid) <= 128 || !lakeapi.ValidStoredEventUUID(uuid) || id == "" || receipt["duplicate"] != false {
		t.Fatal("native event lacks stable disjoint physical UUID and numeric ID", receipt)
	}
	second := normalizedCapture(t, s, token, eventBatch{normalizedTrack("segment", "shared-message")}, 200)
	if duplicate := receiptFrom(t, second, 0); duplicate["event_id"] != id || duplicate["uuid"] != uuid || duplicate["duplicate"] != true {
		t.Fatal("same configured source did not deduplicate across adapters", duplicate)
	}
	posthog := request(t, s, "POST", "/capture/", "", captureBody(token, "shared-message"), 200)
	if posthog["duplicates"] != float64(1) || eventCount(t, s) != 1 {
		t.Fatal("source-bound PostHog did not share producer identity")
	}
	rotated := sourceKey(t, s, projectID, "checkout", "events:write")
	rotatedResult := normalizedCapture(t, s, rotated, eventBatch{normalizedTrack("native", "shared-message")}, 200)
	if receiptFrom(t, rotatedResult, 0)["event_id"] != id {
		t.Fatal("credential rotation changed stable source identity")
	}
	other := sourceKey(t, s, projectID, "other-source", "events:write")
	independent := normalizedCapture(t, s, other, eventBatch{normalizedTrack("native", "shared-message")}, 200)
	if receiptFrom(t, independent, 0)["event_id"] == id {
		t.Fatal("different logical source collided")
	}
	_, legacy := key(t, s, []string{"events:write"}, []string{projectID})
	legacyUUID := lakeapi.SourceEventUUIDPrefix + strings.Repeat("a", 128-len(lakeapi.SourceEventUUIDPrefix))
	request(t, s, "POST", "/capture/", "", captureBody(legacy, legacyUUID), 200)
	var stored string
	if err := s.db.QueryRow(`SELECT uuid FROM events WHERE uuid=?`, legacyUUID).Scan(&stored); err != nil || stored != legacyUUID {
		t.Fatal("legacy PostHog UUID changed", err)
	}
	request(t, s, "POST", "/capture/", "", captureBody(legacy, uuid), 400)
	forged := `{"api_key":"` + legacy + `","uuid":"public-json","event":"purchase","distinct_id":"actor","ingestion":{"Protocol":"native","MessageID":"shared-message"},"source_id":"checkout","message_id":"shared-message"}`
	request(t, s, "POST", "/capture/", "", forged, 200)
	var metadata string
	if err := s.db.QueryRow(`SELECT ingestion_metadata FROM events WHERE uuid='public-json'`).Scan(&metadata); err != nil || metadata != "" {
		t.Fatal("public JSON forged trusted provenance", err)
	}
}

func TestNormalizedMetadataPersistsWithoutChangingBusinessProperties(t *testing.T) {
	t.Parallel()
	s := service(t, 100)
	projectID, token := project(t, s)
	first := normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "metadata")}, 200)
	uuid := receiptFrom(t, first, 0)["uuid"].(string)
	projection, _, err := s.currentEvent(context.Background(), projectID, uuid)
	if err != nil || projection.SourceID != "native" || projection.MessageID != "metadata" || projection.EventType != "track" || !strings.Contains(string(projection.Context), "9007199254740993") {
		t.Fatalf("native metadata was lost or rounded: %+v %v", projection, err)
	}
	var props map[string]any
	json.Unmarshal(projection.Properties, &props)
	if props["token"] != "business" || props["distinct_id"] != "business-distinct" || props["cookieless"] != "business-marker" {
		t.Fatal("PostHog-specific property handling changed native business properties")
	}
	batch, err := s.deliveryBatch(context.Background())
	if err != nil || len(batch) != 1 || batch[0].MessageID != "metadata" || string(batch[0].Context) != string(projection.Context) {
		t.Fatal("queued delivery lost immutable provenance", err)
	}
	var actual int64
	s.db.QueryRow(`SELECT sum(` + acceptance.SQLiteQueueByteExpression() + `) FROM events`).Scan(&actual)
	if count, bytes := queueUsage(t, s); count != 1 || bytes != actual {
		t.Fatal("private provenance is not included in queue capacity")
	}
	privacy := normalizedTrack("native", "privacy")
	privacy.DistinctID = ingestfmt.CookielessSentinel
	privacy.ingestion.Context = json.RawMessage(`{"large":9007199254740993,"ip":"192.0.2.3","session_id":"secret","nested":{"anonymousId":"secret","page":{"url":"https://example.test"}},"list":[{"user_id":"secret"}]}`)
	result := normalizedCapture(t, s, token, eventBatch{privacy}, 200)
	projection, _, err = s.currentEvent(context.Background(), projectID, receiptFrom(t, result, 0)["uuid"].(string))
	if err != nil || strings.Contains(string(projection.Context), "secret") || strings.Contains(string(projection.Context), "192.0.2.3") || !strings.Contains(string(projection.Context), "9007199254740993") {
		t.Fatal("cookieless context retained known identity/IP fields or rounded numeric values", err)
	}
}

func TestNormalizedNumericReceiptsSurviveNativeRestartAndDeletion(t *testing.T) {
	t.Parallel()
	s, config := nativeCoreService(t)
	projectID, token := project(t, s)
	first := normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "stable"), normalizedTrack("native", "stable")}, 200)
	id := receiptFrom(t, first, 0)["event_id"]
	if receiptFrom(t, first, 1)["event_id"] != id || receiptFrom(t, first, 1)["duplicate"] != true {
		t.Fatal("same-batch duplicate changed numeric ID")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	s, err = Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	stopCoreDelivery(s)
	retry := normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "stable")}, 200)
	if receiptFrom(t, retry, 0)["event_id"] != id {
		t.Fatal("restart changed queued event ID")
	}
	duckLakeJourneyDrain(t, s)
	normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "later")}, 200)
	duckLakeJourneyDrain(t, s)
	retry = normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "stable")}, 200)
	if receiptFrom(t, retry, 0)["event_id"] != id || receiptFrom(t, retry, 0)["duplicate"] != true {
		t.Fatal("permanent numeric receipt changed accepted ID")
	}
	fresh := normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "delete-pending")}, 200)
	freshReceipt := receiptFrom(t, fresh, 0)
	var actorID string
	s.control.QueryRow(`SELECT id FROM access_keys WHERE token_hash=?`, hash(adminToken)).Scan(&actorID)
	_, err = s.deleteEvent(mutationContext(actorID), &EventDeleteInput{ID: projectID, UUID: freshReceipt["uuid"].(string), Body: EventDeleteBody{IdempotencyKey: "delete", ExpectedRevision: "0"}})
	if err != nil {
		t.Fatal(err)
	}
	deletedRetry := normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "delete-pending")}, 200)
	if receiptFrom(t, deletedRetry, 0)["event_id"] != freshReceipt["event_id"] {
		t.Fatal("pending deletion lost numeric ID")
	}
}

func TestNormalizedAtomicAdmissionAndActorlessMutation(t *testing.T) {
	t.Parallel()
	s := service(t, 2)
	projectID, token := project(t, s)
	invalid := normalizedTrack("native", "bad")
	invalid.ingestion.Context = json.RawMessage(`[1]`)
	normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "first"), invalid}, 400)
	if eventCount(t, s) != 0 {
		t.Fatal("invalid translated batch partially committed")
	}
	first := normalizedTrack("native", "actorless")
	first.DistinctID = ""
	result := normalizedCapture(t, s, token, eventBatch{first}, 200)
	uuid := receiptFrom(t, result, 0)["uuid"].(string)
	normalizedCapture(t, s, token, eventBatch{normalizedTrack("native", "second"), normalizedTrack("native", "third")}, 503)
	if eventCount(t, s) != 1 {
		t.Fatal("bounded queue partially accepted translated batch")
	}
	attachCoreLake(t, s)
	var actorID string
	s.control.QueryRow(`SELECT id FROM access_keys WHERE token_hash=?`, hash(adminToken)).Scan(&actorID)
	edit := mutationEdit(projectID, uuid, "edit-actorless", "0")
	edit.Body.Snapshot.DistinctID = ""
	edit.Body.Snapshot.Properties = map[string]any{"token": "still-business"}
	if _, err := s.editEvent(mutationContext(actorID), edit); err != nil {
		t.Fatal("actorless native event could not preserve empty actor in correction", err)
	}
	current, _, err := s.currentEvent(context.Background(), projectID, uuid)
	if err != nil || current.DistinctID != "" || current.SourceID != "native" || current.MessageID != "actorless" || !strings.Contains(string(current.Properties), "still-business") {
		t.Fatal("correction changed accepted native provenance", err)
	}
}

func TestNormalizedControlContextNeverReachesSQLiteWALOrProjection(t *testing.T) {
	t.Parallel()
	s := service(t, 100)
	_, token := project(t, s)
	accepted := eventInput{Event: "$identify", DistinctID: "account", Properties: map[string]any{"$anon_distinct_id": "anon", "$set": map[string]any{"plan": "approved"}}, ingestion: &ingestfmt.Metadata{Protocol: "native", MessageID: "accepted-control", EventType: "identify", Context: json.RawMessage(`{"ip":"192.0.2.81","private":"accepted-control-context-marker"}`)}}
	ignored := eventInput{Event: "$identify", DistinctID: ingestfmt.CookielessSentinel, Properties: map[string]any{"$set": map[string]any{"email": "discarded-control-email-marker"}}, ingestion: &ingestfmt.Metadata{Protocol: "segment", MessageID: "ignored-control", EventType: "identify", Context: json.RawMessage(`{"ip":"192.0.2.82","nested":{"session_id":"ignored-control-context-marker"}}`)}}
	response := normalizedCapture(t, s, token, eventBatch{accepted, ignored}, 200)
	if response["identity_ignored"] != float64(1) {
		t.Fatal("cookieless control was not ignored")
	}
	batch, err := s.deliveryBatch(context.Background())
	if err != nil || len(batch) != 2 {
		t.Fatal(err)
	}
	for _, event := range batch {
		if string(event.Context) != `{}` || event.DistinctID != "" || string(event.Properties) != `{}` || event.SourceID == "" || event.MessageID == "" || event.EventType != "identify" {
			t.Fatal("control retained unnecessary raw context or lost required provenance")
		}
	}
	markers := []string{"192.0.2.81", "192.0.2.82", "accepted-control-context-marker", "ignored-control-context-marker", "discarded-control-email-marker"}
	files, err := filepath.Glob(s.dbPathForReceiptTest(t) + "*")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, marker := range markers {
			if strings.Contains(string(data), marker) {
				t.Fatalf("discarded control context %q reached SQLite/WAL", marker)
			}
		}
	}
	attachCoreLake(t, s)
	if err := s.lake.Apply(context.Background(), duckLakeJourneyProjections(t, batch)); err != nil {
		t.Fatal("native control projection failed", err)
	}
	for _, event := range batch {
		projected, err := s.lake.Load(context.Background(), event.ProjectID, event.UUID)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(projected)
		for _, marker := range markers {
			if strings.Contains(string(raw), marker) {
				t.Fatalf("discarded control context %q reached native projection", marker)
			}
		}
	}
}
