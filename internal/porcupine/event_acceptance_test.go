package porcupine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/apierr"
	eventapi "github.com/olup/porcupine/internal/event"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
)

func TestLiveAcceptanceParticipantFailureRollsBackAllState(t *testing.T) {
	t.Parallel()
	for _, rotate := range []bool{false, true} {
		name := "first daily key"
		if rotate {
			name = "daily key rotation"
		}
		t.Run(name, func(t *testing.T) {
			s := service(t, 20)
			projectID, _ := project(t, s)
			if _, err := s.db.Exec(`CREATE TABLE acceptance_test_destination(event_id INTEGER); INSERT INTO identity_profiles(project_id,identified_id,is_identified,traits,version) VALUES(?,'person',1,'{"plan":"old"}',1)`, projectID); err != nil {
				t.Fatal(err)
			}
			if rotate {
				if _, err := s.db.Exec(`INSERT INTO cookieless_keys(day,secret) VALUES('2026-11-01',zeroblob(32))`); err != nil {
					t.Fatal(err)
				}
			}
			now := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
			rules := &eventRules{
				receipts:      s.eventRules.receipts,
				statements:    s.eventRules.statements,
				clock:         func() time.Time { return now },
				queueMax:      20,
				queueMaxBytes: DefaultQueueMaxBytes,
			}
			prepared, err := prepareLiveBatch(projectID, "", eventBatch{
				{UUID: "identify", Event: "$identify", DistinctID: "person", Properties: map[string]any{"$anon_distinct_id": "browser", "$set": map[string]any{"plan": "new"}}},
				{UUID: "page", Event: "$pageview", DistinctID: ingestfmt.CookielessSentinel, Properties: map[string]any{"$current_url": "https://example.test"}},
			}, now, nil)
			if err != nil {
				t.Fatal(err)
			}
			participantCalls := 0
			writer := durableAcceptance{db: s.db, rules: rules, enqueueWebhooks: func(ctx context.Context, tx *sql.Tx, events []eventapi.Event) error {
				participantCalls++
				if len(events) != 1 || events[0].Event != "$pageview" || !strings.HasPrefix(events[0].DistinctID, "cookieless_") {
					t.Fatal("participant did not receive the accepted ordinary event")
				}
				var profiles, links, keys int
				if err := tx.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM identity_profiles WHERE traits='{"plan":"new"}'),(SELECT count(*) FROM identity_links),(SELECT count(*) FROM cookieless_keys WHERE day='2026-11-02')`).Scan(&profiles, &links, &keys); err != nil || profiles != 1 || links != 1 || keys != 1 {
					t.Fatalf("participant was not enlisted with identity and daily key state: %d %d %d %v", profiles, links, keys, err)
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO acceptance_test_destination(event_id) VALUES(?)`, events[0].ID); err != nil {
					t.Fatal(err)
				}
				return errors.New("destination storage unavailable")
			}}
			result, err := writer.Accept(t.Context(), prepared, acceptance.Peer{Address: netip.MustParseAddr("192.0.2.1"), UserAgent: "browser"}, true)
			var failure *acceptance.Failure
			if !errors.As(err, &failure) || failure.Message != "webhook queue unavailable" || !failure.Retry || participantCalls != 1 || result != nil {
				t.Fatalf("failed commit returned an acknowledgment: %+v %v", result, err)
			}
			for _, table := range []string{"events", "identity_links", "event_receipts", "acceptance_test_destination", "tenant_usage"} {
				var count int
				if err := s.db.QueryRow(`SELECT count(*) FROM ` + table).Scan(&count); err != nil || count != 0 {
					t.Fatalf("failed participant committed %s: %d %v", table, count, err)
				}
			}
			var traits string
			var version int
			if err := s.db.QueryRow(`SELECT traits,version FROM identity_profiles WHERE project_id=? AND identified_id='person'`, projectID).Scan(&traits, &version); err != nil || traits != `{"plan":"old"}` || version != 1 {
				t.Fatal("failed participant changed the prior identity profile", traits, version, err)
			}
			var keys, today int
			if err := s.db.QueryRow(`SELECT count(*),count(*) FILTER(WHERE day='2026-11-02') FROM cookieless_keys`).Scan(&keys, &today); err != nil || today != 0 || rotate && keys != 1 || !rotate && keys != 0 {
				t.Fatal("failed participant committed daily secret creation or rotation", keys, today, err)
			}
			if count, bytes := queueUsage(t, s); count != 0 || bytes != 0 {
				t.Fatal("failed participant consumed queue capacity")
			}
		})
	}
}

func TestStandaloneLiveAndHistoricalDedupAcrossRestart(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "events.db")
	s, err := Open(Config{DBPath: path, BootstrapToken: adminToken})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	projectID, ingest := project(t, s)
	importEvent := func(s *Service, uuid string) ImportRowResult {
		row := fmt.Sprintf(`{"uuid":%q,"event":"archived","distinct_id":"user-1","timestamp":"2024-01-01T00:00:00Z","properties":{}}`, uuid)
		return importRowsForTest(t, s, projectID, "events", row)[0]
	}
	if got := request(t, s, "POST", "/capture/", "", captureBody(ingest, "live-first"), 200); got["accepted"] != float64(1) {
		t.Fatalf("initial live acceptance = %v", got)
	}
	if got := importEvent(s, "import-first"); got != (ImportRowResult{Accepted: 1}) {
		t.Fatalf("initial historical acceptance = %+v", got)
	}
	err = s.Close()
	s = nil
	if err != nil {
		t.Fatal(err)
	}

	s, err = Open(Config{DBPath: path})
	if err != nil {
		t.Fatal(err)
	}
	if got := request(t, s, "POST", "/capture/", "", captureBody(ingest, "import-first"), 200); got["accepted"] != float64(0) || got["duplicates"] != float64(1) {
		t.Fatalf("live retry of imported UUID = %v", got)
	}
	if got := importEvent(s, "live-first"); got != (ImportRowResult{Duplicates: 1}) {
		t.Fatalf("historical retry of live UUID = %+v", got)
	}
	if count := eventCount(t, s); count != 2 {
		t.Fatalf("journal contains %d events after both retries, want 2", count)
	}
}

func TestLiveAcceptanceHTTPDoesNotAcknowledgeFailedParticipant(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	projectID, ingest := project(t, s)
	durableAcceptanceForTest(t, s).enqueueWebhooks = func(context.Context, *sql.Tx, []eventapi.Event) error { return errors.New("destination failure") }
	response := request(t, s, "POST", "/capture/", "", captureBody(ingest, "not-acknowledged"), 503)
	if response["accepted"] != nil || response["receipts"] != nil || eventCount(t, s) != 0 {
		t.Fatal("transport acknowledged an uncommitted event", projectID, response)
	}
}

func TestLiveAcceptanceHTTPPreservesAuthorityFailureStatus(t *testing.T) {
	t.Parallel()
	for _, status := range []int{403, 404, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			s := service(t, 10)
			_, ingest := project(t, s)
			// Scope validation succeeds first. Model a fence change or control
			// outage at the existing admission boundary, before journal writes.
			s.eventRules.prepareAcceptance = func(context.Context, string) error {
				return apierr.New(status, "project authority refused")
			}
			before := journalAdmissionSnapshot(t, s)
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/capture/", strings.NewReader(captureBody(ingest, "refused"))))
			if w.Code != status || (w.Header().Get("Retry-After") == "1") != (status == 503) {
				t.Fatalf("status=%d retry=%q body=%s", w.Code, w.Header().Get("Retry-After"), w.Body.String())
			}
			if journalAdmissionSnapshot(t, s) != before {
				t.Fatal("refused HTTP admission changed durable state")
			}
		})
	}
}

func TestLivePreparationPreservesSourceBoundPostHogResponse(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	projectID, _ := project(t, s)
	ingest := sourceKey(t, s, projectID, "web", "events:write")
	body := fmt.Sprintf(`{"api_key":%q,"event":"$pageview","uuid":"message","distinct_id":"actor",
		"timestamp":"2026-01-02T03:04:05Z","sent_at":"2026-01-02T03:04:06Z",
		"properties":{"$browser":"Firefox","$browser_version":9.007199254740993e15,"$device_type":123,
			"$os":"Windows","$os_version":-0.00e+2,"$session_id":"session",
			"$browser_language":"","$locale":"eu","locale":"fr","$pathname":false,"$path":"/café",
			"$referrer":"https://referrer.test/","$search":"?a=1&b=2","$title":"café",
			"$current_url":"https://example.test/?a=1&b=2"}}`, ingest)
	response := request(t, s, "POST", "/capture/", "", body, 200)
	if response["accepted"] != float64(1) || response["receipts"] != nil {
		t.Fatal("source enrichment changed the SDK response flavor", response)
	}
	var metadata string
	if err := s.db.QueryRow(`SELECT ingestion_metadata FROM events`).Scan(&metadata); err != nil {
		t.Fatal(err)
	}
	const want = `{"source_id":"web","message_id":"message","event_type":"pageview","context":{"browser":{"name":"Firefox","version":"9.007199254740993e15"},"client_timestamp":"2026-01-02T03:04:05Z","locale":"eu","os":{"name":"Windows","version":"-0.00e+2"},"page":{"path":"/café","referrer":"https://referrer.test/","search":"?a=1\u0026b=2","title":"café","url":"https://example.test/?a=1\u0026b=2"},"sent_at":"2026-01-02T03:04:06Z","session_id":"session"}}`
	if metadata != want {
		t.Fatalf("stored source metadata = %s, want %s", metadata, want)
	}
}

func TestLivePreparationDerivesExceptionContextAfterNormalization(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	_, token := project(t, s)
	body := fmt.Sprintf(`{"api_key":%q,"event":"$exception","uuid":"error","distinct_id":"actor",
		"timestamp":"2026-01-02T03:04:05Z",
		"properties":{"$current_url":"https://example.test/path?secret=private#fragment",
			"$session_id":"invalid session id","$browser":"discarded"}}`, token)
	request(t, s, "POST", "/capture/", "", body, 200)
	var metadata string
	if err := s.db.QueryRow(`SELECT ingestion_metadata FROM events WHERE uuid='error'`).Scan(&metadata); err != nil {
		t.Fatal(err)
	}
	const want = `{"context":{"client_timestamp":"2026-01-02T03:04:05Z","page":{"url":"https://example.test/path"}}}`
	if metadata != want {
		t.Fatalf("stored exception metadata = %s, want %s", metadata, want)
	}
}

func durableAcceptanceForTest(t testing.TB, s *Service) *durableAcceptance {
	t.Helper()
	a, ok := s.acceptance.(*durableAcceptance)
	if !ok {
		t.Fatal("expected durable acceptance")
	}
	return a
}
func durableResultForTest(t testing.TB, result acceptance.Result) acceptance.DurableResult {
	t.Helper()
	a, ok := result.(acceptance.DurableResult)
	if !ok {
		t.Fatal("expected durable result", result)
	}
	return a
}

// Include complete rows so an overwritten identity or usage watermark is not
// mistaken for an unchanged state merely because its row count stayed equal.
func journalAdmissionSnapshot(t *testing.T, s *Service) string {
	t.Helper()
	var snapshot []any
	for _, table := range []string{"queue_usage", "events", "event_receipts", "identity_profiles", "identity_links", "tenant_usage", "cookieless_keys", "webhook_deliveries"} {
		rows, err := s.db.Query(`SELECT * FROM ` + table + ` ORDER BY 1,2`)
		if err != nil {
			t.Fatal(err)
		}
		columns, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			values := make([]any, len(columns))
			pointers := make([]any, len(columns))
			for i := range values {
				pointers[i] = &values[i]
			}
			if err := rows.Scan(pointers...); err != nil {
				t.Fatal(err)
			}
			snapshot = append(snapshot, []any{table, values})
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func sharedIdentityBatch(t *testing.T, project, prefix string) acceptance.Batch {
	t.Helper()
	batch, err := prepareLiveBatch(project, "", eventBatch{
		{UUID: prefix + "-identify", Event: "$identify", DistinctID: "person", Properties: map[string]any{"$anon_distinct_id": "visitor", "$set": map[string]any{"plan": prefix}}},
		{UUID: prefix + "-page", Event: "visited", DistinctID: "visitor", Properties: map[string]any{}},
	}, time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}
