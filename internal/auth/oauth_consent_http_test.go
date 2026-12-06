package auth

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConsentPageHeaders(t *testing.T) {
	t.Parallel()

	w := httptest.NewRecorder()
	LoginPageHeaders(w)
	ConsentPageHeaders(w, "https://client.example:8443/callback?fixture=1")
	want := map[string]string{
		"Cache-Control":           "no-store",
		"Pragma":                  "no-cache",
		"Referrer-Policy":         "same-origin",
		"X-Content-Type-Options":  "nosniff",
		"Content-Type":            "text/html; charset=utf-8",
		"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https://client.example:8443; frame-ancestors 'none'; base-uri 'none'",
	}
	for name, value := range want {
		if got := w.Header().Get(name); got != value {
			t.Errorf("%s = %q, want %q", name, got, value)
		}
	}
}

func TestReadConsentSubmission(t *testing.T) {
	t.Parallel()

	const issuer = "https://issuer.example"
	const valid = "csrf=fixture&decision=approve"
	for _, tc := range []struct {
		name, body, origin, query string
		tenant                    bool
		decision, errorBody       string
	}{
		{name: "projects", body: valid + "&project=a&project=b", origin: issuer, decision: "approve"},
		{name: "tenant", body: valid + "&tenant=a", origin: issuer, tenant: true, decision: "approve"},
		{name: "denial", body: "csrf=fixture&decision=deny", origin: issuer, tenant: true, decision: "deny"},
		{name: "origin required", body: valid, errorBody: "Invalid consent submission"},
		{name: "csrf required", body: "decision=approve", origin: issuer, errorBody: "Invalid consent submission"},
		{name: "csrf cardinality", body: valid + "&csrf=fixture", origin: issuer, errorBody: "Invalid consent submission"},
		{name: "decision cardinality", body: valid + "&decision=deny", origin: issuer, errorBody: "Invalid consent submission"},
		{name: "query excluded", body: valid, origin: issuer, query: "?fixture=1", errorBody: "Invalid consent submission"},
		{name: "bounded form", body: valid + "&field=" + strings.Repeat("a", 16<<10), origin: issuer, errorBody: "Invalid consent submission"},
		{name: "decision value", body: "csrf=fixture&decision=other", origin: issuer, errorBody: "Invalid consent decision"},
		{name: "tenant submission shape", body: valid + "&project=a", origin: issuer, tenant: true, errorBody: "Invalid consent submission"},
		{name: "tenant submission validation order", body: "csrf=fixture&decision=other&project=a", origin: issuer, tenant: true, errorBody: "Invalid consent submission"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := httptest.NewRequest(http.MethodPost, issuer+"/oauth/consent"+tc.query, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			r.Header.Set("Origin", tc.origin)
			w := httptest.NewRecorder()
			decision, ok := ReadConsentSubmission(w, r, issuer, "fixture", tc.tenant)
			if ok != (tc.errorBody == "") || decision != tc.decision {
				t.Fatalf("submission = (%q, %t), want (%q, %t)", decision, ok, tc.decision, tc.errorBody == "")
			}
			if !ok && (w.Code != http.StatusBadRequest || w.Body.String() != tc.errorBody+"\n") {
				t.Fatalf("error response = (%d, %q), want (400, %q)", w.Code, w.Body.String(), tc.errorBody)
			}
		})
	}
}
