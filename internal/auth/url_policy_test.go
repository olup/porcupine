package auth

import "testing"

func TestAuthURLTransportPolicy(t *testing.T) {
	t.Parallel()
	validators := map[string]func(string) bool{
		"issuer": func(raw string) bool {
			_, err := NormalizeIssuer(raw, false)
			return err == nil
		},
		"redirect":      ValidOAuthRedirect,
		"OIDC endpoint": oidcEndpoint,
		"external issuer": func(raw string) bool {
			config := externalSecurityConfig("https://issuer.example")
			config.Issuer = raw
			_, err := NormalizeExternalConfig(config)
			return err == nil
		},
		"external JWKS URL": func(raw string) bool {
			config := externalSecurityConfig("https://issuer.example")
			config.JWKSURL = raw
			_, err := NormalizeExternalConfig(config)
			return err == nil
		},
	}
	cases := []struct {
		url string
		ok  bool
	}{
		{"https://issuer.example", true},
		{"http://localhost:8080", true},
		{"http://127.0.0.1:8080", true},
		{"http://[::1]:8080", true},
		{"http://issuer.example", false},
		{"http://192.0.2.1", false},
		{"ftp://localhost", false},
	}
	for name, validate := range validators {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, tc := range cases {
				if got := validate(tc.url); got != tc.ok {
					t.Errorf("%s: got %v, want %v", tc.url, got, tc.ok)
				}
			}
		})
	}
}
