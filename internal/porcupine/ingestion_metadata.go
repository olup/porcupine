package porcupine

import (
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/identity"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type storedIngestionMetadata struct {
	SourceID  string          `json:"source_id,omitempty"`
	MessageID string          `json:"message_id,omitempty"`
	EventType string          `json:"event_type,omitempty"`
	Context   json.RawMessage `json:"context"`
}

func prepareIngestionMetadata(event *eventapi.Event, input *ingestfmt.Metadata, configuredSource string) error {
	if input.Protocol != "native" && input.Protocol != "segment" && !(input.Protocol == "posthog" && configuredSource != "" && configuredSource != "posthog") {
		return errors.New("invalid ingestion protocol")
	}
	messageID := input.MessageID
	if messageID == "" {
		messageID = eventapi.NewID()
	}
	if strings.TrimSpace(messageID) == "" || len(messageID) > 1024 {
		return errors.New("message_id must contain 1 to 1024 bytes")
	}
	if input.EventType != "track" && input.EventType != "pageview" && input.EventType != "identify" {
		return errors.New("invalid native event type")
	}
	source := configuredSource
	if source == "" {
		source = input.Protocol
	}
	if !validSourceID(source) {
		return errors.New("invalid configured ingestion source")
	}
	raw := input.Context
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	var object map[string]any
	if len(raw) > 64<<10 || ingestfmt.DecodeJSON(raw, &object) != nil || object == nil {
		return errors.New("context must be an object of at most 64 KiB")
	}
	canonical, err := json.Marshal(object)
	if err != nil || len(canonical) > 64<<10 {
		return errors.New("invalid context or context exceeds 64 KiB")
	}
	event.SourceID, event.MessageID, event.EventType, event.Context = source, messageID, input.EventType, canonical
	digest := sha512.New()
	for _, value := range []string{event.ProjectID, source, messageID} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(value)))
		digest.Write(size[:])
		digest.Write([]byte(value))
	}
	// Every legacy PostHog UUID is at most 128 bytes. This namespace is longer,
	// so it remains disjoint even when an old producer chose a matching prefix.
	event.UUID = lakeapi.SourceEventUUIDPrefix + hex.EncodeToString(digest.Sum(nil))
	return nil
}

func prepareLiveMetadata(event *eventapi.Event, input eventInput, source string) error {
	metadata := input.ingestion
	keepClock := !identity.IsControl(event.Event) &&
		(metadata == nil || input.sentAt.valid) && (input.Timestamp != "" || input.sentAt.raw != "")
	if metadata == nil {
		if source == "" && !keepClock {
			return nil
		}
		var context map[string]any
		if event.Event == "$exception" {
			context = lakeapi.PostHogContextFromJSON(event.Properties)
		} else {
			context = lakeapi.PostHogContext(input.Properties)
		}
		if keepClock {
			if input.Timestamp != "" && len(input.Timestamp) <= 128 {
				context["client_timestamp"] = input.Timestamp
			}
			if input.sentAt.raw != "" {
				context["sent_at"] = input.sentAt.raw
			}
		}
		raw, _ := json.Marshal(context)
		if source == "" {
			event.Context = raw
			return nil
		}
		provenance := ingestfmt.Metadata{MessageID: input.UUID, EventType: lakeapi.PostHogEventType(event.Event), Context: raw, Protocol: "posthog"}
		return prepareIngestionMetadata(event, &provenance, source)
	}
	if keepClock {
		withClock := *metadata
		withClock.Context = clockContext(metadata.Context, input.Timestamp, input.sentAt.raw)
		metadata = &withClock
	}
	return prepareIngestionMetadata(event, metadata, source)
}

func clockContext(raw json.RawMessage, timestamp, sentAt string) json.RawMessage {
	object := map[string]json.RawMessage{}
	if len(raw) != 0 && (json.Unmarshal(raw, &object) != nil || object == nil) {
		return raw
	}
	if timestamp != "" && len(timestamp) <= 128 {
		object["client_timestamp"], _ = json.Marshal(timestamp)
	}
	if sentAt != "" {
		object["sent_at"], _ = json.Marshal(sentAt)
	}
	encoded, _ := json.Marshal(object)
	return encoded
}

func encodeIngestionMetadata(event eventapi.Event) string {
	if event.SourceID == "" && len(event.Context) == 0 {
		return ""
	}
	raw, _ := json.Marshal(storedIngestionMetadata{event.SourceID, event.MessageID, event.EventType, event.Context})
	return string(raw)
}

func decodeIngestionMetadata(event *eventapi.Event, raw string) error {
	if raw == "" {
		return nil
	}
	var value storedIngestionMetadata
	if json.Unmarshal([]byte(raw), &value) != nil {
		return errors.New("invalid stored ingestion metadata")
	}
	event.SourceID, event.MessageID, event.EventType, event.Context = value.SourceID, value.MessageID, value.EventType, value.Context
	return nil
}
