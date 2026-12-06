package auth

import "slices"

// OnlyProjectPermissions reports whether every permission belongs to the project
// permission catalog. Callers decide whether an empty set is acceptable.
func OnlyProjectPermissions(permissions []string) bool {
	for _, permission := range permissions {
		if !slices.Contains(projectPermissionNames, permission) {
			return false
		}
	}
	return true
}

func SingleExplicitProject(projects []string) bool {
	return len(projects) == 1 && projects[0] != "" && projects[0] != "*"
}

// AllowsProjectGrants checks every requested permission on every requested
// project. Callers still validate that the requested grant sets are nonempty.
func (a Principal) AllowsProjectGrants(permissions, projects []string) bool {
	for _, project := range projects {
		for _, permission := range permissions {
			if !Authorize(a, permission, project) {
				return false
			}
		}
	}
	return true
}
