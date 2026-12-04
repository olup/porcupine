package importer

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func benchmarkPostHogRow(b testing.TB, encodedProperties bool) []byte {
	b.Helper()
	properties := map[string]any{
		"$browser": "Chrome", "$os": "Mac OS X", "$current_url": "https://example.test/analytics?q=test", "$lib": "posthog-js", "$lib_version": "1.0.0",
		"token": "synthetic-only", "$ip": "192.0.2.1", "enabled": true, "count": json.Number("9007199254740993"),
		"message": strings.Repeat("normal multilingual text é — with newline\n and quote\". ", 46),
		"context": map[string]any{"page": strings.Repeat("article ", 180), "tags": []any{"question", "answer", "feedback"}, "metadata": map[string]any{"group": "synthetic", "rank": 12, "active": true}},
		"result":  map[string]any{"response": strings.Repeat("response with context. ", 80), "items": []any{map[string]any{"id": "one", "count": 4}, map[string]any{"id": "two", "count": 9}}},
	}
	var propertyValue any = properties
	if encodedProperties {
		encoded, err := json.Marshal(properties)
		if err != nil {
			b.Fatal(err)
		}
		propertyValue = string(encoded)
	}
	raw, err := json.Marshal(map[string]any{"uuid": "550e8400-e29b-41d4-a716-446655440000", "event": "question_submitted", "distinct_id": "synthetic-user", "timestamp": "2026-11-18T12:34:56.123456Z", "properties": propertyValue, "elements_chain": "button.primary > span"})
	if err != nil {
		b.Fatal(err)
	}
	return raw
}

func BenchmarkParsePostHogNestedProperties(b *testing.B) {
	for _, encoding := range []string{"object", "string"} {
		b.Run(encoding, func(b *testing.B) {
			raw := benchmarkPostHogRow(b, encoding == "string")
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				row, err := ParsePostHog(raw, "events")
				if err != nil || len(row.Event.Properties) == 0 {
					b.Fatal("parse failed", err)
				}
			}
		})
	}
}

func BenchmarkBuildBatchNestedProperties(b *testing.B) {
	for _, encoding := range []string{"object", "string"} {
		b.Run(encoding, func(b *testing.B) {
			raw := benchmarkPostHogRow(b, encoding == "string")
			const rows = 1024
			data := bytes.Repeat(append(raw, '\n'), rows)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				var offset int64
				state := ChunkState{Kind: "events", Format: "posthog"}
				for offset < int64(len(data)) {
					batch, err := BuildBatch(context.Background(), bytes.NewReader(data[offset:]), state, int64(len(data))-offset, DefaultBatchPolicy())
					if err != nil {
						b.Fatal(err)
					}
					if batch.ConsumedBytes == 0 || batch.State.Counts.Invalid != 0 {
						b.Fatal("unexpected parser state")
					}
					offset += batch.ConsumedBytes
					state = batch.State
				}
				if state.Counts.Rows != rows {
					b.Fatal("wrong row count")
				}
			}
		})
	}
}
