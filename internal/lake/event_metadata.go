package lake

import (
	"bytes"
	"encoding/json"

	"github.com/olup/porcupine/internal/event"
)

type contextField struct {
	name    string
	keys    []string
	number  bool
	session bool
}

var postHogContextFields = map[string][]contextField{
	"browser": {{name: "name", keys: []string{"$browser"}}, {name: "version", keys: []string{"$browser_version"}, number: true}},
	"device":  {{name: "type", keys: []string{"$device_type"}}},
	"os":      {{name: "name", keys: []string{"$os"}}, {name: "version", keys: []string{"$os_version"}, number: true}},
	"page":    {{name: "path", keys: []string{"$pathname", "$path"}}, {name: "referrer", keys: []string{"$referrer"}}, {name: "search", keys: []string{"$search"}}, {name: "title", keys: []string{"$title"}}, {name: "url", keys: []string{"$current_url"}}},
}
var postHogContextScalars = []contextField{{name: "locale", keys: []string{"$browser_language", "$locale", "locale"}}, {name: "session_id", keys: []string{"$session_id"}, session: true}}

// Missing metadata marks a legacy PostHog input. Explicit source metadata is
// immutable input provenance and is never inferred again after a correction.
func EventWithMetadata(event event.Event) event.Event {
	if event.SourceID == "" {
		event.SourceID = "posthog"
	}
	if event.MessageID == "" {
		event.MessageID = event.UUID
	}
	if event.EventType == "" {
		event.EventType = PostHogEventType(event.Event)
	}
	if len(event.Context) == 0 {
		event.Context, _ = json.Marshal(PostHogContextFromJSON(event.Properties))
	}
	return event
}

func PostHogEventType(name string) string {
	switch name {
	case "$pageview":
		return "pageview"
	case "$identify", "$set":
		return "identify"
	default:
		return "track"
	}
}

// PostHogContext derives context from the decoded properties of a live event.
func PostHogContext(properties map[string]any) map[string]any {
	cookieless, _ := properties["cookieless"].(bool)
	return postHogContext(properties, cookieless, postHogProperty)
}

func PostHogContextFromJSON(raw json.RawMessage) map[string]any {
	var properties map[string]json.RawMessage
	_ = json.Unmarshal(raw, &properties)
	return postHogContext(properties, string(properties["cookieless"]) == "true", postHogRawProperty)
}

func postHogContext[T any](properties map[string]T, cookieless bool, property func(T, bool) string) map[string]any {
	context := map[string]any{}
	for group, fields := range postHogContextFields {
		var values map[string]string
		for _, field := range fields {
			if value := postHogContextValue(properties, field, property); value != "" {
				if values == nil {
					values = make(map[string]string, len(fields))
				}
				values[field.name] = value
			}
		}
		if len(values) > 0 {
			context[group] = values
		}
	}
	for _, field := range postHogContextScalars {
		if field.session && cookieless {
			continue
		}
		if value := postHogContextValue(properties, field, property); value != "" {
			context[field.name] = value
		}
	}
	return context
}

func postHogContextValue[T any](properties map[string]T, field contextField, property func(T, bool) string) string {
	for _, key := range field.keys {
		if value := property(properties[key], field.number); value != "" {
			return value
		}
	}
	return ""
}

func postHogProperty(value any, numeric bool) string {
	switch value := value.(type) {
	case string:
		return value
	case json.Number:
		if numeric {
			if value == "" {
				return "0"
			}
			return string(value)
		}
	case nil, bool, map[string]any, []any:
	default:
		// In-process callers can supply Go numeric types and JSON marshalers.
		raw, err := json.Marshal(value)
		if err == nil {
			return postHogRawProperty(raw, numeric)
		}
	}
	return ""
}

func postHogRawProperty(raw json.RawMessage, numeric bool) string {
	if len(raw) == 0 {
		return ""
	}
	var text string
	if json.Unmarshal(raw, &text) == nil && text != "" {
		return text
	}
	if numeric {
		var number json.Number
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if decoder.Decode(&number) == nil {
			return string(number)
		}
	}
	return ""
}

// The same field specification drives old physical-row reads and new Go
// projections, so adding context does not require rewriting historical parts.
func validEventContext(raw json.RawMessage) bool {
	var object map[string]json.RawMessage
	return json.Unmarshal(raw, &object) == nil && object != nil
}
