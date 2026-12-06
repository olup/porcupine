package auth

import (
	"net/http"
	"reflect"
	"testing"
)

func TestResourceChallenge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, metadataURL    string
		interactive, invalid bool
		want                 string
	}{
		{name: "legacy", want: `Bearer realm="porcupine"`},
		{name: "machine API invalid", metadataURL: "https://data.example/.well-known/oauth-protected-resource/api/v1", invalid: true, want: `Bearer realm="porcupine", resource_metadata="https://data.example/.well-known/oauth-protected-resource/api/v1", error="invalid_token"`},
		{name: "interactive MCP", metadataURL: "https://data.example/.well-known/oauth-protected-resource/mcp", interactive: true, want: `Bearer realm="porcupine", resource_metadata="https://data.example/.well-known/oauth-protected-resource/mcp", scope="events:read management:read"`},
		{name: "interactive API invalid", metadataURL: "https://data.example/.well-known/oauth-protected-resource/api/v1", interactive: true, invalid: true, want: `Bearer realm="porcupine", resource_metadata="https://data.example/.well-known/oauth-protected-resource/api/v1", scope="events:read management:read", error="invalid_token"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			headers := http.Header{"Www-Authenticate": {"old"}, "Cache-Control": {"public"}}
			SetResourceChallenge(headers, tc.metadataURL, tc.interactive, tc.invalid)
			if got := headers.Values("WWW-Authenticate"); !reflect.DeepEqual(got, []string{tc.want}) {
				t.Errorf("challenge = %v, want %q", got, tc.want)
			}
			if got := headers.Get("Cache-Control"); got != "no-store" {
				t.Errorf("cache control = %q", got)
			}
		})
	}
}

func TestProtectedResourceMetadata(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, resource, issuer string
		interactive            bool
		wantScopes             []string
	}{
		{name: "builtin API", resource: "https://data.example/api/v1", issuer: "https://data.example", wantScopes: Permissions()},
		{name: "external MCP", resource: "https://data.example/mcp", issuer: "https://issuer.example", wantScopes: Permissions()},
		{name: "interactive MCP", resource: "https://data.example/mcp", issuer: "https://data.example", interactive: true, wantScopes: []string{"events:read", "management:read"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := map[string]any{
				"resource":                 tc.resource,
				"authorization_servers":    []string{tc.issuer},
				"scopes_supported":         tc.wantScopes,
				"bearer_methods_supported": []string{"header"},
			}
			if got := ProtectedResourceMetadata(tc.resource, tc.issuer, tc.interactive); !reflect.DeepEqual(got, want) {
				t.Errorf("metadata = %v, want %v", got, want)
			}
		})
	}
}
