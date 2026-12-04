package porcupine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"slices"

	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/query"
)

func analyticsCredentialScope(ctx context.Context, project string) query.CredentialScope {
	a, ok := ctx.Value(actorContextKey{}).(auth.Principal)
	if !ok || a.ID == "" || !auth.Authorize(a, "events:read", project) {
		return query.CredentialScope{}
	}
	sortCopy := func(values []string) []string {
		copy := slices.Clone(values)
		slices.Sort(copy)
		return copy
	}
	a.Permissions = sortCopy(a.Permissions)
	a.Projects = sortCopy(a.Projects)
	a.TenantIDs = sortCopy(a.TenantIDs)
	a.TenantAdmins = sortCopy(a.TenantAdmins)
	a.ProjectPermissions = maps.Clone(a.ProjectPermissions)
	for id, permissions := range a.ProjectPermissions {
		a.ProjectPermissions[id] = sortCopy(permissions)
	}
	scope := struct {
		Principal            auth.Principal
		GrantProjects        []string
		GrantPermissions     []string
		GrantAll, GrantAdmin bool
	}{Principal: a}
	if a.External != nil {
		scope.GrantProjects = sortCopy(a.External.Projects())
		scope.GrantPermissions = sortCopy(a.External.Permissions())
		scope.GrantAll, scope.GrantAdmin = a.External.AllProjects(), a.External.Operator()
	}
	encoded, _ := json.Marshal(scope)
	return sha256.Sum256(encoded)
}
