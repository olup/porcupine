package auth

import "net/http"

const ProtectedResourceMetadataPath = "/.well-known/oauth-protected-resource"

func SetResourceChallenge(headers http.Header, metadataURL string, interactive, invalid bool) {
	challenge := `Bearer realm="porcupine"`
	if metadataURL != "" {
		challenge += `, resource_metadata="` + metadataURL + `"`
	}
	if interactive {
		challenge += `, scope="events:read management:read"`
	}
	if invalid {
		challenge += `, error="invalid_token"`
	}
	headers.Set("WWW-Authenticate", challenge)
	headers.Set("Cache-Control", "no-store")
}

func ProtectedResourceMetadata(resource, issuer string, interactive bool) map[string]any {
	scopes := Permissions()
	if interactive {
		scopes = InteractiveReadScopes()
	}
	return map[string]any{"resource": resource, "authorization_servers": []string{issuer}, "scopes_supported": scopes, "bearer_methods_supported": []string{"header"}}
}
