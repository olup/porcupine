package porcupine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
)

type slowUpload struct {
	started chan struct{}
	once    sync.Once
	io.Reader
}

func (s *slowUpload) Read(p []byte) (int, error) {
	s.once.Do(func() { close(s.started) })
	return s.Reader.Read(p)
}
func TestCapturePressureLeavesTokenExchangeAvailable(t *testing.T) {
	t.Parallel()
	f := newOAuthIntegration(t)
	f.s.captureSlots = make(chan struct{}, 1)
	h := f.s.Handler()
	reader, writer := io.Pipe()
	upload := &slowUpload{started: make(chan struct{}), Reader: reader}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/capture/", upload))
	}()
	<-upload.started
	defer func() { writer.Close(); <-done; reader.Close() }()
	for _, path := range []string{"/capture/", "/e/", "/i/v0/e/", "/batch/"} {
		reply := httptest.NewRecorder()
		req := httptest.NewRequest("POST", path, strings.NewReader("invalid"))
		req.Header.Set("Origin", "https://app.example.test")
		h.ServeHTTP(reply, req)
		if reply.Code != 503 || reply.Header().Get("Retry-After") == "" {
			t.Fatalf("%s saturated capture status %d", path, reply.Code)
		}
		if reply.Header().Get("Access-Control-Allow-Origin") != "*" || reply.Header().Get("Access-Control-Expose-Headers") != "Retry-After" {
			t.Fatalf("%s browser cannot read Retry-After", path)
		}
	}
	// Exchange using the actual HTTP server while the capture slot is occupied.
	f.token(t, "bootstrap", adminToken, f.host.URL+"/api/v1")
}

func TestHostedCaptureWaitsBeforeDecoding(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		buffer := newTestBuffer(t, testBufferConfig(), func(context.Context, acceptance.FlushBatch) error { return nil })
		pressure := &hostedCapturePressure{buffer: buffer, waiters: make(chan struct{}, 1)}
		s := &Service{captureSlots: make(chan struct{}, 1), capturePressure: pressure}
		mux := http.NewServeMux()
		handler := s.ingestionCORS(s.registerCaptureRoutes(mux), mux)
		s.captureSlots <- struct{}{}
		waitingBody := &slowUpload{started: make(chan struct{}), Reader: strings.NewReader("invalid")}
		waiting := httptest.NewRecorder()
		go handler.ServeHTTP(waiting, httptest.NewRequest(http.MethodPost, "/batch/", waitingBody))
		synctest.Wait()
		if len(pressure.waiters) != 1 {
			t.Fatal("capture did not queue at the active request limit")
		}
		if got := pressure.retryAfter(); got != hostedCaptureCooldown {
			t.Fatalf("first capture waiter left %s of pressure, want %s", got, hostedCaptureCooldown)
		}
		select {
		case <-waitingBody.started:
			t.Fatal("queued capture read its body")
		default:
		}

		time.Sleep(hostedCaptureMaxWait / 2)
		overflowBody := &slowUpload{started: make(chan struct{}), Reader: strings.NewReader("invalid")}
		overflow := httptest.NewRequest(http.MethodPost, "/capture/", overflowBody)
		overflow.Header.Set("Origin", "https://app.example.test")
		rejected := httptest.NewRecorder()
		handler.ServeHTTP(rejected, overflow)
		checkCaptureConcurrencyResponse(t, rejected)
		if rejected.Header().Get("Access-Control-Allow-Origin") != "*" || rejected.Header().Get("Access-Control-Expose-Headers") != "Retry-After" {
			t.Fatal("browser cannot read the overload retry header")
		}
		select {
		case <-overflowBody.started:
			t.Fatal("overflow capture read its body")
		default:
		}

		<-s.captureSlots
		synctest.Wait()
		if waiting.Code != http.StatusBadRequest || !strings.Contains(waiting.Body.String(), "invalid event JSON") {
			t.Fatalf("queued capture did not run after slot release: %d %s", waiting.Code, waiting.Body)
		}
		if len(pressure.waiters) != 0 || len(s.captureSlots) != 0 {
			t.Fatal("processed capture retained an admission slot")
		}
		if got := pressure.retryAfter(); got != hostedCaptureCooldown {
			t.Fatalf("guard overflow left %s of capture pressure, want %s", got, hostedCaptureCooldown)
		}
		time.Sleep(hostedCaptureCooldown)
		if got := pressure.retryAfter(); got != 0 {
			t.Fatalf("guard overflow pressure lingered past cooldown: %s", got)
		}
	})
}

func TestHostedCaptureAbandonsWait(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"timeout", "cancellation"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				slots, waiters := make(chan struct{}, 1), make(chan struct{}, 1)
				slots <- struct{}{}
				pressure := &hostedCapturePressure{waiters: waiters}
				handler := limitHostedCapture(slots, pressure, func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusNoContent)
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/capture/", nil)
				reply := httptest.NewRecorder()
				go handler.ServeHTTP(reply, req)
				synctest.Wait()
				if len(waiters) != 1 {
					t.Fatal("capture did not wait")
				}
				started := time.Now()
				if name == "timeout" {
					time.Sleep(hostedCaptureMaxWait)
				} else {
					cancel()
				}
				synctest.Wait()
				checkCaptureConcurrencyResponse(t, reply)
				if name == "cancellation" && time.Since(started) != 0 {
					t.Fatal("canceled capture waited for its timer")
				}
				if len(waiters) != 0 || len(slots) != 1 {
					t.Fatal("abandoned capture changed active capacity or retained a waiter")
				}
				<-slots
				retry := httptest.NewRecorder()
				handler.ServeHTTP(retry, httptest.NewRequest(http.MethodPost, "/capture/", nil))
				if retry.Code != http.StatusNoContent || len(slots) != 0 {
					t.Fatal("capture could not reuse the active slot")
				}
			})
		})
	}
}

func checkCaptureConcurrencyResponse(t *testing.T, reply *httptest.ResponseRecorder) {
	t.Helper()
	if reply.Code != http.StatusServiceUnavailable || reply.Body.String() != "{\"error\":\"temporarily_unavailable\"}\n" ||
		reply.Header().Get("Retry-After") != "1" || reply.Header().Get("Cache-Control") != "no-store" || reply.Header().Get("Pragma") != "no-cache" {
		t.Fatalf("unexpected overload response: %d %v %s", reply.Code, reply.Header(), reply.Body)
	}
}

func TestCaptureBatchLimit(t *testing.T) {
	t.Parallel()
	s := service(t, 2000)
	_, key := project(t, s)
	event := `{"event":"sample","distinct_id":"alice","api_key":"` + key + `"}`
	oversized := "[" + strings.Repeat(event+",", 1000) + event + "]"
	for _, body := range []string{oversized, `{"batch":` + oversized + `}`} {
		request(t, s, "POST", "/batch/", "", body, 400)
	}
	var pending int
	if err := s.db.QueryRow("SELECT count(*) FROM events").Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("oversized batch left %d events: %v", pending, err)
	}
	atLimit := "[" + strings.Repeat(event+",", 999) + event + "]"
	result := request(t, s, "POST", "/batch/", "", atLimit, 200)
	if result["accepted"] != float64(1000) {
		t.Fatal("batch at supported limit was not accepted")
	}
}

func FuzzCaptureBatch(f *testing.F) {
	for _, s := range []string{"null", "[]", `[{"properties":{"language":"fr"}}]`, "[{},1]", "[[[]]]"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > maxBodyBytes {
			return
		}
		var events eventBatch
		err := json.Unmarshal([]byte(raw), &events)
		if err == nil && len(events) > maxCaptureEvents {
			t.Fatal("accepted oversized capture batch")
		}
	})
}

func TestCaptureRejectsEmptyAuthEvenWithAValidPublicKey(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	_, key := project(t, s)
	for _, headers := range [][]string{{""}, {"", "Bearer invalid"}} {
		req := httptest.NewRequest("POST", "/capture/", strings.NewReader(captureBody(key, "event")))
		req.Header["Authorization"] = headers
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != 401 || eventCount(t, s) != 0 {
			t.Fatalf("ambiguous authentication accepted: %d", w.Code)
		}
	}
}
