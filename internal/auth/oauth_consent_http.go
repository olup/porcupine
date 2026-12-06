package auth

import (
	"crypto/subtle"
	"net/http"
	"net/url"
)

// ConsentPageHeaders adds the redirect-aware HTML headers to LoginPageHeaders.
// The authorization request has already validated the registered redirect URI.
func ConsentPageHeaders(w http.ResponseWriter, redirectURI string) {
	w.Header().Set("Referrer-Policy", "same-origin")
	callback, _ := url.Parse(redirectURI)
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' "+callback.Scheme+"://"+callback.Host+"; frame-ancestors 'none'; base-uri 'none'")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
}

// ReadConsentSubmission checks the browser form before the caller validates
// the selected grants. Tenant consent cannot include project selections.
func ReadConsentSubmission(w http.ResponseWriter, r *http.Request, issuer, csrf string, tenantConsent bool) (string, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if r.Header.Get("Origin") != issuer || r.URL.RawQuery != "" || r.ParseForm() != nil || len(r.PostForm["csrf"]) != 1 || subtle.ConstantTimeCompare([]byte(r.PostForm.Get("csrf")), []byte(csrf)) != 1 || len(r.PostForm["decision"]) != 1 || tenantConsent && len(r.PostForm["project"]) != 0 {
		http.Error(w, "Invalid consent submission", http.StatusBadRequest)
		return "", false
	}
	decision := r.PostForm.Get("decision")
	if decision != "deny" && decision != "approve" {
		http.Error(w, "Invalid consent decision", http.StatusBadRequest)
		return "", false
	}
	return decision, true
}
