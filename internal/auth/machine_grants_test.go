package auth

import "testing"

func TestOnlyProjectPermissions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		permissions []string
		want        bool
	}{
		{"empty subset", nil, true},
		{"catalog", ProjectPermissions(), true},
		{"duplicates", []string{"events:read", "events:read"}, true},
		{"instance administrator", []string{"events:read", "instance:admin"}, false},
		{"tenant administrator", []string{"tenant:admin"}, false},
		{"unknown", []string{"events:read", "unknown"}, false},
		{"empty permission", []string{""}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := OnlyProjectPermissions(tc.permissions); got != tc.want {
				t.Fatalf("OnlyProjectPermissions(%v) = %v, want %v", tc.permissions, got, tc.want)
			}
		})
	}
}

func TestSingleExplicitProject(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		projects []string
		want     bool
	}{
		{"no projects", nil, false},
		{"one project", []string{"project-a"}, true},
		{"empty ID", []string{""}, false},
		{"wildcard", []string{"*"}, false},
		{"two projects", []string{"project-a", "project-b"}, false},
		{"duplicate project", []string{"project-a", "project-a"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := SingleExplicitProject(tc.projects); got != tc.want {
				t.Fatalf("SingleExplicitProject(%v) = %v, want %v", tc.projects, got, tc.want)
			}
		})
	}
}

func TestPrincipalAllowsProjectGrants(t *testing.T) {
	t.Parallel()
	parent := Principal{
		Permissions: []string{"events:read", "events:write"},
		Projects:    []string{"project-a", "project-b"},
		ProjectPermissions: map[string][]string{
			"project-a": {"events:read"},
			"project-b": {"events:write"},
		},
	}
	for _, tc := range []struct {
		name        string
		parent      Principal
		permissions []string
		projects    []string
		want        bool
	}{
		{"allowed read", parent, []string{"events:read"}, []string{"project-a"}, true},
		{"allowed write", parent, []string{"events:write"}, []string{"project-b"}, true},
		{"different project permission", parent, []string{"events:read"}, []string{"project-b"}, false},
		{"cross-product", parent, parent.Permissions, parent.Projects, false},
		{"ungranted project", parent, []string{"events:read"}, []string{"project-c"}, false},
		{"wildcard parent", Principal{Permissions: []string{"events:read"}, Projects: []string{"*"}}, []string{"events:read"}, []string{"project-a", "project-b"}, true},
		{"absent permission", parent, []string{"pipelines:write"}, []string{"project-a"}, false},
		{"empty requested permissions", parent, nil, []string{"project-c"}, true},
		{"empty requested projects", parent, []string{"pipelines:write"}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.parent.AllowsProjectGrants(tc.permissions, tc.projects); got != tc.want {
				t.Fatalf("AllowsProjectGrants(%v, %v) = %v, want %v", tc.permissions, tc.projects, got, tc.want)
			}
		})
	}
}
