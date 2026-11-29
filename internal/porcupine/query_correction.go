package porcupine

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

const (
	maxEventCorrectionMatches       = 1000
	maxEventCorrectionSampleBytes   = 64 << 10
	maxEventCorrectionRollbackBytes = 512 << 10
)

type EventsEditInput struct {
	ID   string `path:"id" doc:"Project identifier"`
	Body EventsEditBody
}

type EventsEditBody struct {
	Where           string                  `json:"where" minLength:"1" maxLength:"16384" doc:"One read-only DuckDB predicate over the project's projected events."`
	PropertiesSQL   string                  `json:"properties_sql" minLength:"1" maxLength:"16384" doc:"One read-only DuckDB expression returning a complete JSON properties object for each selected event."`
	Parameters      map[string]string       `json:"parameters,omitempty" doc:"Bound DuckDB scalar parameters for either expression."`
	TimeRange       AnalyticsQueryTimeRange `json:"time_range,omitzero" required:"false" doc:"Inclusive from and exclusive to in RFC3339 occurrence time."`
	DryRun          bool                    `json:"dry_run,omitempty" doc:"Preview the count, sample and digest of the proposed corrections without writing events."`
	IncludeRollback bool                    `json:"include_rollback,omitempty" doc:"Dry run only. Return the previous properties for every changed event so the caller can undo the correction."`
	PreviewDigest   string                  `json:"preview_digest,omitempty" doc:"Required on confirmation. Use the digest returned by the dry run."`
	IdempotencyKey  string                  `json:"idempotency_key,omitempty" maxLength:"200" doc:"Required on confirmation. Reuse the key when retrying the same request."`
}

type EventCorrectionResponse struct {
	ProjectID      string                    `json:"project_id"`
	MutationID     string                    `json:"mutation_id,omitempty" doc:"Durable correction job ID."`
	State          string                    `json:"state" enum:"preview,pending,applied,failed"`
	MatchedCount   int                       `json:"matched_count" doc:"Number of events whose properties would change or were queued to change."`
	AppliedCount   int                       `json:"applied_count"`
	FailedCount    int                       `json:"failed_count"`
	PreviewDigest  string                    `json:"preview_digest,omitempty"`
	Sample         []EventCorrectionSample   `json:"sample,omitempty" doc:"Up to five before-and-after examples within a 64 KiB budget."`
	Rollback       []EventCorrectionRollback `json:"rollback,omitempty" doc:"Previous properties for each changed event, returned only when requested on preview. Save this array to undo later."`
	Changes        []EventCorrectionChange   `json:"changes,omitempty" doc:"Event UUIDs and revisions written by an applied job. Returned by the status operation."`
	CreatedAt      string                    `json:"created_at,omitempty"`
	AppliedAt      string                    `json:"applied_at,omitempty"`
	rollbackDigest string
	ErrorCode      string `json:"error_code,omitempty"`
}

type EventCorrectionChange struct {
	UUID     string `json:"uuid"`
	Revision string `json:"revision" doc:"Decimal revision written by this job."`
}

type EventCorrectionSample struct {
	UUID   string         `json:"uuid"`
	Before map[string]any `json:"before"`
	After  map[string]any `json:"after"`
}

type EventCorrectionRollback struct {
	UUID           string `json:"uuid"`
	PropertiesJSON string `json:"properties_json" doc:"Previous properties encoded as JSON text to preserve exact values across transports."`
}

type EventCorrectionUndoInput struct {
	ID         string `path:"id"`
	MutationID string `path:"mutation_id"`
	Body       struct {
		IdempotencyKey string                    `json:"idempotency_key" minLength:"1" maxLength:"200"`
		Rollback       []EventCorrectionRollback `json:"rollback" minItems:"1" maxItems:"1000" doc:"The rollback array saved from the original preview."`
	}
}

type EventsEditOutput struct {
	Status int
	Body   EventCorrectionResponse
}

type EventCorrectionStatusOutput struct{ Body EventCorrectionResponse }

type eventCorrectionTarget struct {
	ExpectedRevision uint64
	Projection       lakeapi.EventProjection
}

type eventPropertyReplacement struct {
	UUID       string
	Revision   uint64
	Properties json.RawMessage
}

func (s *Service) registerEventCorrections(api huma.API, op func(string, string, string, string, auth.OperationAccess, int) huma.Operation) {
	const base = "/api/v1/projects/{id}/event-corrections"
	edit := auth.OperationAccess{Permission: "events:edit", AdditionalPermissions: []string{"events:read"}, ProjectParameter: "id"}
	read := auth.OperationAccess{Permission: "events:read", ProjectParameter: "id"}
	operation := op("edit-events", "POST", base, "Preview or queue SQL-computed event property corrections", edit, 202)
	operation.Description = "Use dry_run: true with a project-scoped SQL where predicate and a properties_sql expression returning a complete JSON object. Confirm with the same expressions, preview_digest, and an idempotency_key. Confirmation returns 409 if the plan changed. Poll get-event-correction for status. Request include_rollback on the preview and save its rollback array if you may want to undo the correction."
	previewResponse := &huma.MediaType{}
	operation.Responses["200"] = &huma.Response{Description: "Dry-run preview", Content: map[string]*huma.MediaType{"application/json": previewResponse}}
	huma.Register(api, operation, s.editEvents)
	previewResponse.Schema = operation.Responses["202"].Content["application/json"].Schema
	huma.Register(api, op("get-event-correction", "GET", base+"/{mutation_id}", "Read the state, counts, and applied event revisions of a property correction", read, 200), s.getEventCorrection)
	huma.Register(api, op("undo-event-correction", "POST", base+"/{mutation_id}/undo", "Queue restoration from a saved rollback array if every corrected event is still at the revision written by the job", edit, 202), s.undoEventCorrection)
}

func (s *Service) editEvents(ctx context.Context, input *EventsEditInput) (*EventsEditOutput, error) {
	body := input.Body
	var rollbackDigest string
	if strings.TrimSpace(body.Where) == "" || strings.TrimSpace(body.PropertiesSQL) == "" {
		return nil, apierr.New(400, "where and properties_sql are required and cannot be blank")
	}
	if body.DryRun {
		if body.PreviewDigest != "" {
			return nil, apierr.New(400, "preview_digest is for confirmation")
		}
	} else {
		planDigest, inverseDigest, ok := strings.Cut(body.PreviewDigest, ".")
		if !ok || !validCorrectionDigest(planDigest) || !validCorrectionDigest(inverseDigest) {
			return nil, apierr.New(400, "pass the preview_digest from a dry run")
		}
		rollbackDigest = inverseDigest
		if body.IncludeRollback {
			return nil, apierr.New(400, "include_rollback is for a dry run")
		}
		if err := validateCorrectionKey(body.IdempotencyKey); err != nil {
			return nil, err
		}
	}
	if err := s.analyticsProject(ctx, input.ID); err != nil {
		return nil, err
	}
	if err := validateQueryParameters(body.Parameters); err != nil {
		return nil, err
	}
	timeRange, err := body.TimeRange.queryRange()
	if err != nil {
		return nil, err
	}
	reader := s.interactiveReader()
	if reader == nil || s.lake == nil {
		return nil, apierr.New(503, "analytics storage is not configured")
	}

	// Hash the same semantic inputs for preview and confirmation. An exact
	// request accepted earlier can be replayed even after its rows have changed.
	operation := struct {
		Project, Actor, Where, PropertiesSQL string
		Parameters                           map[string]string
		TimeRange                            *lakeapi.QueryTimeRange
	}{input.ID, principal(ctx).ID, body.Where, body.PropertiesSQL, body.Parameters, timeRange}
	if len(operation.Parameters) == 0 {
		operation.Parameters = nil
	}
	operationKey, err := correctionDigest(operation)
	if err != nil {
		return nil, err
	}
	preview := EventCorrectionResponse{ProjectID: input.ID, State: "preview"}
	selectEvents := func(ctx context.Context) ([]eventCorrectionTarget, error) {
		result, err := s.queries.EventCorrectionSelection(ctx, reader, input.ID, body.Where, body.PropertiesSQL, body.Parameters, timeRange, maxEventCorrectionMatches)
		if err != nil {
			return nil, err
		}
		replacements := make([]eventPropertyReplacement, 0, len(result.Data))
		for _, row := range result.Data {
			var uuid, revision string
			if json.Unmarshal(row["uuid"], &uuid) != nil || json.Unmarshal(row["revision"], &revision) != nil {
				return nil, apierr.New(503, "invalid event correction selection")
			}
			seq, err := strconv.ParseUint(revision, 10, 63)
			if err != nil {
				return nil, apierr.New(503, "invalid event correction revision")
			}
			replacements = append(replacements, eventPropertyReplacement{uuid, seq, row["new_properties"]})
		}
		targets, previous, err := s.prepareEventCorrections(ctx, input.ID, replacements)
		if err != nil {
			return nil, err
		}
		changes := make([]eventPropertyReplacement, len(targets))
		rollback := make([]EventCorrectionRollback, len(targets))
		for i, target := range targets {
			uuid := target.Projection.UUID
			changes[i] = eventPropertyReplacement{uuid, target.ExpectedRevision, target.Projection.Properties}
			raw, _ := json.Marshal(previous[i])
			rollback[i] = EventCorrectionRollback{uuid, string(raw)}
		}
		if body.DryRun {
			if err := preview.setPreview(targets, previous, rollback, body.IncludeRollback); err != nil {
				return nil, err
			}
		}
		digest, err := correctionDigest(struct {
			Request string
			Changes []eventPropertyReplacement
		}{operationKey, changes})
		if err != nil {
			return nil, err
		}
		inverseDigest, err := correctionDigest(rollback)
		if err != nil {
			return nil, err
		}
		digest += "." + inverseDigest
		if body.DryRun {
			preview.PreviewDigest = digest
		} else if digest != body.PreviewDigest {
			return nil, correctionChanged()
		}
		return targets, nil
	}
	if body.DryRun {
		if _, err := selectEvents(ctx); err != nil {
			return nil, err
		}
		return &EventsEditOutput{Status: http.StatusOK, Body: preview}, nil
	}
	return s.queueEventCorrections(ctx, input.ID, body.IdempotencyKey, operationKey+":"+body.PreviewDigest, rollbackDigest, selectEvents)
}

func (s *Service) prepareEventCorrections(ctx context.Context, project string, replacements []eventPropertyReplacement) ([]eventCorrectionTarget, []map[string]any, error) {
	slices.SortFunc(replacements, func(a, b eventPropertyReplacement) int { return strings.Compare(a.UUID, b.UUID) })
	ids := make([]string, len(replacements))
	for i, replacement := range replacements {
		if !lakeapi.ValidStoredEventUUID(replacement.UUID) || i > 0 && replacement.UUID == ids[i-1] {
			return nil, nil, apierr.New(400, "each correction must identify a different valid event UUID")
		}
		ids[i] = replacement.UUID
	}
	current, err := s.lake.LoadEventProjections(ctx, project, ids)
	if errors.Is(err, lakeapi.ErrEventCorrectionSelectionTooLarge) {
		return nil, nil, apierr.New(413, "correction input is too large; narrow where or time_range")
	}
	if err != nil {
		return nil, nil, apierr.New(503, "event storage unavailable")
	}
	targets := make([]eventCorrectionTarget, 0, len(replacements))
	previous := make([]map[string]any, 0, len(replacements))
	for _, replacement := range replacements {
		row, ok := current[replacement.UUID]
		if !ok || row.Revision != replacement.Revision {
			return nil, nil, correctionChanged()
		}
		var properties map[string]any
		if len(replacement.Properties) > maxBodyBytes {
			return nil, nil, apierr.New(413, "replacement properties exceed 1 MiB")
		}
		if ingestfmt.DecodeJSON(replacement.Properties, &properties) != nil || properties == nil {
			return nil, nil, apierr.Detailed(422, "invalid_event_correction_properties", "Each replacement must be a JSON object", "Return a complete properties object.", "")
		}
		before, err := decodeCorrectionProperties(row.Properties)
		if err != nil {
			return nil, nil, err
		}
		if sameCorrectionProperties(before, properties) {
			continue
		}
		snapshot := EventSnapshot{Event: row.Event.Event, DistinctID: row.DistinctID, Timestamp: row.Timestamp, Properties: properties}
		projection, err := prepareMutation(row, false, "edit", replacement.Revision, &snapshot)
		if err != nil {
			return nil, nil, err
		}
		after, err := decodeCorrectionProperties(projection.Properties)
		if err != nil {
			return nil, nil, err
		}
		if sameCorrectionProperties(before, after) {
			continue
		}
		snapshot.Properties = after
		if encoded, err := json.Marshal(snapshot); err != nil || len(encoded) > maxBodyBytes {
			return nil, nil, apierr.New(413, "event snapshot exceeds 1 MiB")
		}
		targets = append(targets, eventCorrectionTarget{replacement.Revision, projection})
		previous = append(previous, before)
	}
	return targets, previous, nil
}

func decodeCorrectionProperties(raw json.RawMessage) (map[string]any, error) {
	var properties map[string]any
	if ingestfmt.DecodeJSON(raw, &properties) != nil || properties == nil {
		return nil, apierr.New(503, "invalid stored event properties")
	}
	return properties, nil
}

func sameCorrectionProperties(a, b map[string]any) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return bytes.Equal(left, right)
}

func (response *EventCorrectionResponse) setPreview(targets []eventCorrectionTarget, before []map[string]any, rollback []EventCorrectionRollback, includeRollback bool) error {
	response.MatchedCount = len(targets)
	sampleBudget := maxEventCorrectionSampleBytes
	for i, target := range targets[:min(len(targets), 5)] {
		after, err := decodeCorrectionProperties(target.Projection.Properties)
		if err != nil {
			return err
		}
		sample := EventCorrectionSample{target.Projection.UUID, before[i], after}
		raw, _ := json.Marshal(sample)
		if len(raw) <= sampleBudget {
			sampleBudget -= len(raw)
			response.Sample = append(response.Sample, sample)
		}
	}
	if includeRollback {
		raw, _ := json.Marshal(rollback)
		if len(raw) > maxEventCorrectionRollbackBytes {
			return apierr.New(413, "rollback data exceeds 512 KiB; narrow where or time_range")
		}
		response.Rollback = rollback
	}
	return nil
}

func (s *Service) undoEventCorrection(ctx context.Context, input *EventCorrectionUndoInput) (*EventsEditOutput, error) {
	if err := validateCorrectionKey(input.Body.IdempotencyKey); err != nil {
		return nil, err
	}
	if err := s.analyticsProject(ctx, input.ID); err != nil {
		return nil, err
	}
	if s.lake == nil {
		return nil, apierr.New(503, "analytics storage is not configured")
	}
	result, err := s.getEventCorrection(ctx, &EventMutationInput{ID: input.ID, MutationID: input.MutationID})
	if err != nil {
		return nil, err
	}
	if result.Body.State != "applied" || len(result.Body.Changes) == 0 {
		return nil, apierr.New(409, "only a completed correction with changed events can be undone")
	}
	rollback := input.Body.Rollback
	slices.SortFunc(rollback, func(a, b EventCorrectionRollback) int { return strings.Compare(a.UUID, b.UUID) })
	digest, err := correctionDigest(rollback)
	if err != nil {
		return nil, err
	}
	if result.Body.rollbackDigest == "" || digest != result.Body.rollbackDigest {
		return nil, apierr.New(409, "rollback does not match the original correction preview")
	}
	if len(rollback) != len(result.Body.Changes) {
		return nil, apierr.New(400, "rollback must contain the previous properties for every event in the job")
	}
	revisions := make(map[string]uint64, len(rollback))
	for _, target := range result.Body.Changes {
		revision, err := strconv.ParseUint(target.Revision, 10, 63)
		if err != nil {
			return nil, apierr.New(503, "invalid event correction revision")
		}
		revisions[target.UUID] = revision
	}
	replacements := make([]eventPropertyReplacement, 0, len(rollback))
	for _, member := range rollback {
		revision, ok := revisions[member.UUID]
		if !ok {
			return nil, apierr.New(400, "rollback contains an event outside this correction or a duplicate")
		}
		delete(revisions, member.UUID)
		if !json.Valid([]byte(member.PropertiesJSON)) {
			return nil, apierr.New(400, "rollback contains invalid properties_json")
		}
		replacements = append(replacements, eventPropertyReplacement{member.UUID, revision, json.RawMessage(member.PropertiesJSON)})
	}
	slices.SortFunc(replacements, func(a, b eventPropertyReplacement) int { return strings.Compare(a.UUID, b.UUID) })
	requestDigest, err := correctionDigest(struct {
		Actor, CorrectionID string
		Replacements        []eventPropertyReplacement
	}{principal(ctx).ID, input.MutationID, replacements})
	if err != nil {
		return nil, err
	}
	return s.queueEventCorrections(ctx, input.ID, input.Body.IdempotencyKey, "undo:"+requestDigest, "", func(ctx context.Context) ([]eventCorrectionTarget, error) {
		targets, _, err := s.prepareEventCorrections(ctx, input.ID, replacements)
		if err != nil {
			return nil, err
		}
		if len(targets) != len(replacements) {
			return nil, apierr.New(400, "rollback does not change every event in the job")
		}
		return targets, nil
	})
}

func (s *Service) queueEventCorrections(ctx context.Context, project, key, request, rollbackDigest string, selectEvents func(context.Context) ([]eventCorrectionTarget, error)) (*EventsEditOutput, error) {
	keyHash, requestHash := hash(key), hash(request)
	var result EventCorrectionResponse
	var err error
	if s.hostedMutations != nil {
		result, err = s.hostedMutations.acceptEventCorrectionsHosted(ctx, project, keyHash, requestHash, rollbackDigest, selectEvents, s.authorizeHostedMutation)
	} else {
		result, err = s.acceptEventCorrectionsStandalone(ctx, project, keyHash, requestHash, rollbackDigest, selectEvents)
	}
	if err != nil {
		return nil, err
	}
	return &EventsEditOutput{Status: http.StatusAccepted, Body: result}, nil
}

func (s *Service) getEventCorrection(ctx context.Context, input *EventMutationInput) (*EventCorrectionStatusOutput, error) {
	var result EventCorrectionResponse
	var err error
	if s.hostedMutations != nil {
		result, err = s.hostedMutations.hostedEventCorrectionStatus(ctx, input.ID, input.MutationID)
	} else {
		result, err = s.standaloneEventCorrectionStatus(ctx, input.ID, input.MutationID)
	}
	if err != nil {
		return nil, err
	}
	return &EventCorrectionStatusOutput{Body: result}, nil
}

func validateCorrectionKey(key string) error {
	if strings.TrimSpace(key) == "" || len(key) > 200 {
		return apierr.New(400, "idempotency_key must contain 1 to 200 bytes and cannot be blank")
	}
	return nil
}

func validCorrectionDigest(raw string) bool {
	digest, err := hex.DecodeString(raw)
	return err == nil && len(digest) == 32 && raw == strings.ToLower(raw)
}

func correctionDigest(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", apierr.New(400, "invalid event correction")
	}
	return hash(string(raw)), nil
}

func correctionChanged() error {
	return apierr.Detailed(409, "event_correction_changed", "The selected events or replacement values changed", "Run a fresh preview before confirming, or check for newer revisions before undoing.", "")
}
