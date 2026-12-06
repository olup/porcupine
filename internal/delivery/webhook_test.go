package delivery

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type webhookTransport func(*http.Request) (*http.Response, error)

func (f webhookTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSendWebhookHeadersAndBoundedResponse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		status, size int
		code         string
	}{{"success", 204, 0, ""}, {"rejected", 429, 1, "http_rejected"}, {"oversized", 200, (64 << 10) + 1, "invalid_response"}} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: webhookTransport(func(r *http.Request) (*http.Response, error) {
				body, _ := io.ReadAll(r.Body)
				if r.Method != "POST" || r.URL.String() != "https://example.com/hook" || r.Header.Get("Idempotency-Key") != "delivery-one" || r.Header.Get("X-Porcupine-Delivery-ID") != "delivery-one" || r.Header.Get("Authorization") != "Bearer synthetic" || r.Header.Get("Content-Type") != "application/json" || string(body) != "{}" {
					t.Fatal("webhook contract changed")
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", tc.size)))}, nil
			})}
			status, code := SendWebhook(context.Background(), client, WebhookMessage{Endpoint: "https://example.com/hook", DeliveryID: "delivery-one", Payload: "{}", Headers: map[string]string{"Authorization": "Bearer synthetic"}})
			if status != tc.status || code != tc.code {
				t.Fatalf("got %d %s", status, code)
			}
		})
	}
}

func TestRetryableWebhookStatus(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		retry  bool
	}{
		{0, true}, {200, false}, {204, false}, {307, false},
		{400, false}, {407, false}, {408, true}, {409, false},
		{424, false}, {425, true}, {426, false}, {428, false},
		{429, true}, {430, false}, {499, false}, {500, true}, {599, true},
	} {
		if got := RetryableWebhookStatus(tc.status); got != tc.retry {
			t.Errorf("status %d: retry = %t; want %t", tc.status, got, tc.retry)
		}
	}
}

func TestWebhookBackoff(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		attempt int
		delay   time.Duration
	}{
		{0, time.Second}, {1, time.Second}, {2, 2 * time.Second},
		{3, 4 * time.Second}, {12, 2048 * time.Second},
		{13, time.Hour}, {100, time.Hour},
	} {
		if got := WebhookBackoff(tc.attempt); got != tc.delay {
			t.Errorf("attempt %d: delay = %s; want %s", tc.attempt, got, tc.delay)
		}
	}
}
