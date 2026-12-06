package operationcontract

import (
	"reflect"
	"testing"

	"github.com/olup/porcupine/internal/auth"
)

func TestOperationBuilderSecurity(t *testing.T) {
	t.Parallel()
	access := auth.OperationAccess{
		Permission: "events:read", ProjectParameter: "id",
		InstancePermissions:   []string{"management:read"},
		AdditionalPermissions: []string{"events:read", "events:edit", "management:read"},
	}
	for _, tc := range []struct {
		name                           string
		resourcesEnabled, externalAuth bool
		want                           []map[string][]string
	}{
		{name: "native bearer", want: []map[string][]string{{"bearerAuth": {}}}},
		{name: "builtin issuer", resourcesEnabled: true, want: []map[string][]string{{"oauth2": {"events:read", "management:read", "events:edit"}}, {"serviceKey": {}}}},
		{name: "external issuer", resourcesEnabled: true, externalAuth: true, want: []map[string][]string{{"oauth2": {}}, {"serviceKey": {}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			build := NewBuilder(1024, tc.resourcesEnabled, tc.externalAuth)
			op := build("example", "POST", "/api/v1/projects/{id}/example", "Example", access, 202)
			if op.OperationID != "example" || op.Method != "POST" || op.Path != "/api/v1/projects/{id}/example" || op.Summary != "Example" || op.DefaultStatus != 202 || op.MaxBodyBytes != 1024 {
				t.Fatalf("operation fields not preserved: %#v", op)
			}
			if !reflect.DeepEqual(op.Metadata["access"], access) {
				t.Fatalf("metadata = %#v, want %#v", op.Metadata["access"], access)
			}
			if !reflect.DeepEqual(op.Security, tc.want) {
				t.Fatalf("security = %#v, want %#v", op.Security, tc.want)
			}
			for _, status := range []string{"400", "401", "403", "404", "409", "410", "413", "415", "422", "429", "500", "503"} {
				res, ok := op.Responses[status]
				if !ok || res.Content["application/json"].Schema.Type != "object" || !reflect.DeepEqual(res.Content["application/json"].Schema, res.Content["application/problem+json"].Schema) {
					t.Fatalf("missing or different error schemas for status %s", status)
				}
			}
		})
	}
}
