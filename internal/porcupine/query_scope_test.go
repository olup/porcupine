package porcupine

import (
	"context"
	"testing"

	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/query"
)

func TestAnalyticsCredentialScopeIncludesGrantsAndIdentity(t *testing.T) {
	t.Parallel()
	principal := auth.Principal{ID: "reader", Projects: []string{"a", "b"}, Permissions: []string{"events:read", "management:read"},
		ProjectPermissions: map[string][]string{"a": {"events:read", "management:read"}, "b": {"events:read"}}}
	key := func(actor auth.Principal, project string) query.CredentialScope {
		return analyticsCredentialScope(context.WithValue(t.Context(), actorContextKey{}, actor), project)
	}
	want := key(principal, "a")
	if want == (query.CredentialScope{}) || key(principal, "outside") != (query.CredentialScope{}) {
		t.Fatal("expected a scope only for an authorized read")
	}
	other := principal
	other.Projects = []string{"b", "a"}
	other.Permissions = []string{"management:read", "events:read"}
	other.ProjectPermissions = map[string][]string{"b": {"events:read"}, "a": {"management:read", "events:read"}}
	if key(other, "a") != want {
		t.Fatal("equivalent grants must share the same scope")
	}
	other.ProjectPermissions["a"] = []string{"events:read"}
	if key(other, "a") == want {
		t.Fatal("changed project permissions reused the original credential scope")
	}
	other = principal
	other.ID = "another-reader"
	if key(other, "a") == want {
		t.Fatal("different credential reused the original credential scope")
	}
}
