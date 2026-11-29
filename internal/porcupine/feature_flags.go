package porcupine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/featureflags"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
)

type FeatureFlagInput struct {
	ID   string            `path:"id" doc:"Project identifier"`
	Key  string            `path:"key" maxLength:"200" doc:"Stable flag key used by the SDK."`
	Body featureflags.Flag `doc:"Full flag definition. The path supplies the flag key."`
}

type FeatureFlagDeleteInput struct {
	ID  string `path:"id" doc:"Project identifier"`
	Key string `path:"key" maxLength:"200" doc:"Stable flag key used by the SDK."`
}

type FeatureFlagOutput struct{ Body featureflags.Flag }
type FeatureFlagListOutput struct {
	Body struct {
		Flags []featureflags.Flag `json:"flags"`
	}
}

func (s *Service) registerFeatureFlags(api huma.API, op func(string, string, string, string, auth.OperationAccess, int) huma.Operation) {
	const path = "/api/v1/projects/{id}/feature-flags"
	read := auth.OperationAccess{Permission: "management:read", ProjectParameter: "id"}
	write := auth.OperationAccess{Permission: "management:write", ProjectParameter: "id"}
	huma.Register(api, op("list-feature-flags", http.MethodGet, path, "List the current feature flag definitions for a project", read, 200), s.listFeatureFlags)
	put := op("put-feature-flag", http.MethodPut, path+"/{key}", "Create or replace a flag definition with ordered targeting rules, rollout percentages and optional variants", write, 200)
	put.Description = "The key is stable across rollouts. Rules use properties supplied by the SDK at evaluation time. Payloads are visible to browser clients."
	put.Errors = append(put.Errors, 409)
	huma.Register(api, put, s.putFeatureFlag)
	huma.Register(api, op("delete-feature-flag", http.MethodDelete, path+"/{key}", "Delete a feature flag definition", write, 204), s.deleteFeatureFlag)
}

func (s *Service) listFeatureFlags(ctx context.Context, input *ProjectIDInput) (*FeatureFlagListOutput, error) {
	flags, err := s.featureFlags.List(ctx, s.control, input.ID)
	if err != nil {
		return nil, featureFlagError(err)
	}
	out := &FeatureFlagListOutput{}
	out.Body.Flags = flags
	return out, nil
}

func (s *Service) putFeatureFlag(ctx context.Context, input *FeatureFlagInput) (*FeatureFlagOutput, error) {
	flag := input.Body
	if flag.Key != "" && flag.Key != input.Key {
		return nil, apierr.New(400, "flag key must agree with the path")
	}
	flag.Key = input.Key
	if err := featureflags.Validate(flag); err != nil {
		return nil, apierr.New(400, err.Error())
	}
	if err := s.updateFeatureFlag(ctx, input.ID, input.Key, &flag); err != nil {
		return nil, err
	}
	return &FeatureFlagOutput{Body: flag}, nil
}

func (s *Service) deleteFeatureFlag(ctx context.Context, input *FeatureFlagDeleteInput) (*struct{}, error) {
	return nil, s.updateFeatureFlag(ctx, input.ID, input.Key, nil)
}

func featureFlagError(err error) error {
	switch {
	case errors.Is(err, featureflags.ErrNotFound), errors.Is(err, errHostedProjectFenced):
		return apierr.New(404, "feature flag or project not found")
	case errors.Is(err, featureflags.ErrLimit):
		return apierr.New(409, "project feature flag capacity reached")
	default:
		return apierr.New(503, "feature flag storage unavailable")
	}
}

func (s *Service) updateFeatureFlag(ctx context.Context, project, key string, flag *featureflags.Flag) error {
	tx, err := s.control.BeginTx(ctx, nil)
	if err != nil {
		return featureFlagError(err)
	}
	defer tx.Rollback()
	if s.shared != nil {
		if _, err := lockActiveHostedProject(ctx, tx, project); err != nil {
			return featureFlagError(err)
		}
	}
	if err := s.featureFlags.Update(ctx, tx, project, key, flag); err != nil {
		return featureFlagError(err)
	}
	if err := tx.Commit(); err != nil {
		return featureFlagError(err)
	}
	return nil
}

type flagEvaluationRequest struct {
	APIKey           string         `json:"api_key"`
	Token            string         `json:"token"`
	DistinctID       string         `json:"distinct_id"`
	PersonProperties map[string]any `json:"person_properties"`
	FlagKeys         []string       `json:"flag_keys"`
}

type flagEvaluationMetadata struct {
	Payload string `json:"payload"`
}

type evaluatedFlag struct {
	Key      string                  `json:"key"`
	Enabled  bool                    `json:"enabled"`
	Variant  string                  `json:"variant,omitempty"`
	Metadata *flagEvaluationMetadata `json:"metadata,omitempty"`
}

type flagEvaluationResponse struct {
	Flags                     map[string]evaluatedFlag `json:"flags"`
	RequestID                 string                   `json:"requestId"`
	ComputedAt                int64                    `json:"evaluatedAt"`
	ErrorsWhileComputingFlags bool                     `json:"errorsWhileComputingFlags"`
}

// Resolve authority and the current rules revision without reading the definitions.
func (s *Service) flagProject(ctx context.Context, token string) (id string, revision int64, err error) {
	if !strings.HasPrefix(token, clientIngestionKeyPrefix) || len(token) > 128 {
		return "", 0, sql.ErrNoRows
	}
	project := "json_extract(k.projects, '$[0]')"
	scopeSize := "json_array_length(k.projects)"
	if s.shared != nil {
		project = "(CAST(k.projects AS jsonb)->>0)"
		scopeSize = "jsonb_array_length(CAST(k.projects AS jsonb))"
	}
	err = s.control.QueryRowContext(ctx, `SELECT p.id,coalesce(f.revision,0) FROM access_keys k
JOIN projects p ON p.id=`+project+`
LEFT JOIN project_feature_flags f ON f.project_id=p.id
WHERE k.token_hash=$1 AND k.kind='client_ingestion' AND k.revoked_at IS NULL
AND `+scopeSize+`=1 AND p.id<>'*' AND p.ingestion_mode='mixed'
AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)`, hash(token)).Scan(&id, &revision)
	return id, revision, err
}

func (s *Service) evaluateFeatureFlags(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if v := r.URL.Query().Get("v"); v != "" && v != "2" {
		problem(w, 400, "feature flag evaluation requires v=2")
		return
	}
	raw, ok := readBodyBounded(w, r, false, 64<<10, "64 KiB")
	if !ok {
		return
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var input flagEvaluationRequest
	if decoder.Decode(&input) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		problem(w, 400, "invalid feature flag evaluation JSON")
		return
	}
	if strings.TrimSpace(input.DistinctID) == "" || len(input.DistinctID) > 255 || input.DistinctID == ingestfmt.CookielessSentinel {
		problem(w, 400, "feature flag evaluation requires a distinct_id of 1 to 255 bytes unique to the subject")
		return
	}
	if input.APIKey != "" && input.Token != "" && input.APIKey != input.Token {
		problem(w, 400, "feature flag evaluation credentials must match")
		return
	}
	token := input.Token
	if input.APIKey != "" {
		token = input.APIKey
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	project, revision, err := s.flagProject(ctx, token)
	if errors.Is(err, sql.ErrNoRows) {
		problem(w, 401, "invalid feature flag project credential")
		return
	}
	if err != nil {
		problem(w, 503, "feature flag project authority unavailable")
		return
	}
	flags, err := s.featureFlags.Active(ctx, s.control, project, revision)
	if err != nil {
		problem(w, 503, "feature flag definitions unavailable")
		return
	}
	selected := make(map[string]bool, len(input.FlagKeys))
	for _, key := range input.FlagKeys {
		selected[key] = true
	}
	result := flagEvaluationResponse{
		Flags:      make(map[string]evaluatedFlag, len(flags)),
		RequestID:  eventapi.NewID(),
		ComputedAt: s.clock().UnixMilli(),
	}
	for _, flag := range flags {
		if len(selected) != 0 && !selected[flag.Key] {
			continue
		}
		value := featureflags.Evaluate(flag, input.DistinctID, input.PersonProperties)
		entry := evaluatedFlag{Key: flag.Key, Enabled: value.Enabled, Variant: value.Variant}
		if len(value.Payload) != 0 {
			entry.Metadata = &flagEvaluationMetadata{Payload: string(value.Payload)}
		}
		result.Flags[flag.Key] = entry
	}
	write(w, 200, result)
}

func (s *Service) servePostHogFlagConfig(w http.ResponseWriter, r *http.Request) {
	if !s.allowCaptureOrigin(w, r) {
		return
	}
	token := r.PathValue("token")
	if !strings.HasPrefix(token, clientIngestionKeyPrefix) || len(token) > 128 {
		problem(w, 404, "unsupported PostHog browser configuration")
		return
	}
	// Static capabilities only. The evaluation request checks the key against the project.
	write(w, 200, map[string]bool{"hasFeatureFlags": true})
}
