package operationcontract

import (
	"fmt"
	"net/http"
	"slices"

	"github.com/danielgtaylor/huma/v2"
	"github.com/olup/porcupine/internal/auth"
)

// NewBuilder supplies the common HTTP and MCP operation metadata.
func NewBuilder(maxBodyBytes int64, resourcesEnabled, externalAuthEnabled bool) func(string, string, string, string, auth.OperationAccess, int) huma.Operation {
	return func(id, method, path, summary string, access auth.OperationAccess, status int) huma.Operation {
		responses := map[string]*huma.Response{}
		errorSchema := &huma.Schema{Type: "object", Properties: map[string]*huma.Schema{"error": {Type: "string"}, "code": {Type: "string", Description: "Stable error category when available."}, "hint": {Type: "string", Description: "Safe recovery guidance when available."}, "field": {Type: "string", Description: "Query identifier or parameter involved, when safe to return."}}, Required: []string{"error"}}
		for _, code := range []int{400, 401, 403, 404, 409, 410, 413, 415, 422, 429, 500, 503} {
			responses[fmt.Sprint(code)] = &huma.Response{Description: http.StatusText(code), Content: map[string]*huma.MediaType{
				"application/json": {Schema: errorSchema}, "application/problem+json": {Schema: errorSchema},
			}}
		}
		security := []map[string][]string{{"bearerAuth": {}}}
		if resourcesEnabled {
			scopes := []string{access.Permission}
			for _, permission := range append(append([]string{}, access.InstancePermissions...), access.AdditionalPermissions...) {
				if !slices.Contains(scopes, permission) {
					scopes = append(scopes, permission)
				}
			}
			security = []map[string][]string{{"oauth2": scopes}, {"serviceKey": {}}}
			if externalAuthEnabled {
				security = []map[string][]string{{"oauth2": {}}, {"serviceKey": {}}}
			}
		}
		return huma.Operation{OperationID: id, Method: method, Path: path, Summary: summary, DefaultStatus: status,
			MaxBodyBytes: maxBodyBytes, Security: security,
			Metadata: map[string]any{"access": access}, Responses: responses}
	}
}
