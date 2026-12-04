package importer

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestImportRowsActualPostHogJSONLines(t *testing.T) {
	t.Parallel()
	for _, properties := range []string{`{"large":9007199254740993,"$current_url":"https://example.test/"}`, `"{\"large\":9007199254740993,\"$current_url\":\"https://example.test/\"}"`} {
		raw := fmt.Sprintf(`{"uuid":"archive-1","event":"$autocapture","distinct_id":"anon","timestamp":"2024-01-02T03:04:05.123456Z","properties":%s,"person_id":"internal-not-app","person_properties":{"stale":true},"elements_chain":"button.example","created_at":"2024-01-03T01:00:00Z"}`, properties)
		row, err := ParsePostHog([]byte(raw), "events")
		if err != nil || row.Event.Timestamp != "2024-01-02T03:04:05.123456Z" || !strings.Contains(string(row.Event.Properties), `9007199254740993`) || !strings.Contains(string(row.Event.Properties), `$elements_chain`) {
			t.Fatal("actual PostHog event normalization failed", err)
		}
	}
	for _, raw := range []string{`{}`, `{"uuid":"x","uuid":"y","event":"v","distinct_id":"u","timestamp":"2024-01-01T00:00:00Z"}`, `{"uuid":"x","event":"v","distinct_id":"$posthog_cookieless","timestamp":"2024-01-01T00:00:00Z"}`, `{"uuid":"x","event":"v","distinct_id":"u","timestamp":"yesterday"}`, `{"uuid":"x","event":"v","distinct_id":"u","timestamp":"2024-01-01T00:00:00Z","properties":[]}`} {
		if _, err := ParsePostHog([]byte(raw), "events"); err == nil {
			t.Errorf("malformed import row accepted: %s", raw)
		}
	}
	row, err := ParsePostHog([]byte(`{"uuid":"old-cookieless","event":"$pageview","distinct_id":"cookieless_archived_daily_hash","timestamp":"2024-01-01 00:00:00.001000","properties":{"cookieless":true,"$session_id":"private","$ip":"192.0.2.1"}}`), "events")
	if err != nil || strings.Contains(string(row.Event.Properties), "private") || strings.Contains(string(row.Event.Properties), "192.0.2.1") {
		t.Fatal("archived cookieless data reconstructed identity or kept known identifiers")
	}
}

func TestPostHogImportNormalizesExceptionGrouping(t *testing.T) {
	t.Parallel()
	raw := `{"uuid":"archived-error","event":"$exception","distinct_id":"archived-visitor","timestamp":"2026-11-20T13:00:00Z","properties":{"$exception_fingerprint":"external-fingerprint","$exception_list":[{"type":"TypeError","value":"failed token=private"}],"invoice":9007199254740993}}`
	row, err := ParsePostHog([]byte(raw), "events")
	if err != nil {
		t.Fatal(err)
	}
	properties := string(row.Event.Properties)
	if strings.Contains(properties, "external-fingerprint") || strings.Contains(properties, "private") ||
		!strings.Contains(properties, `"$exception_fingerprint":"`) || !strings.Contains(properties, `"invoice":9007199254740993`) {
		t.Fatalf("incorrect stored exception metadata: %s", properties)
	}
}

func TestPostHogImportPropertiesValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, properties string
		valid            bool
	}{
		{"empty", `{}`, true},
		{"null", `null`, false},
		{"array", `[]`, false},
		{"scalar", `true`, false},
		{"duplicate", `{"x":1,"x":2}`, false},
		{"nested duplicate", `{"nested":{"x":1,"x":2}}`, false},
		{"array duplicate", `{"nested":[{"x":1,"x":2}]}`, false},
		{"escaped duplicate", `{"x":1,"\u0078":2}`, false},
		{"second object", `{} {}`, false},
		{"trailing text", `{} trailing`, false},
		{"invalid number", `{"n":01}`, false},
		{"valid depth", `{"deep":` + strings.Repeat(`[`, 62) + `1` + strings.Repeat(`]`, 62) + `}`, true},
		{"representation depth boundary", `{"deep":` + strings.Repeat(`[`, 63) + `1` + strings.Repeat(`]`, 63) + `}`, false},
		{"invalid depth", `{"deep":` + strings.Repeat(`[`, 64) + `1` + strings.Repeat(`]`, 64) + `}`, false},
	}
	for _, tc := range cases {
		for _, encoded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/encoded=%t", tc.name, encoded), func(t *testing.T) {
				t.Parallel()
				properties := tc.properties
				if encoded {
					data, err := json.Marshal(properties)
					if err != nil {
						t.Fatal(err)
					}
					properties = string(data)
				}
				raw := fmt.Sprintf(`{"uuid":"u","event":"page","distinct_id":"visitor","timestamp":"2024-01-01T00:00:00Z","properties":%s}`, properties)
				_, err := ParsePostHog([]byte(raw), "events")
				valid := tc.valid || tc.name == "representation depth boundary" && encoded
				if (err == nil) != valid {
					t.Fatalf("valid=%t: %v", valid, err)
				}
			})
		}
	}
}

func TestPostHogImportPropertiesPreserveNumbersAndScrubSecrets(t *testing.T) {
	t.Parallel()
	properties := `{"large":9007199254740993,"decimal":1.2300,"negative":-0,"exponent":1e+9999,"nested":{"z":2,"a":1},"html":"<>&","token":"private","api_key":"private","$ip":"private","ip":"private","ip_address":"private","client_ip":"private","remote_addr":"private","x-forwarded-for":"private"}`
	for _, encoded := range []bool{false, true} {
		for _, existingChain := range []bool{false, true} {
			t.Run(fmt.Sprintf("encoded=%t/existingChain=%t", encoded, existingChain), func(t *testing.T) {
				t.Parallel()
				input := properties
				chain := "button <primary>"
				if existingChain {
					input = strings.TrimSuffix(input, "}") + `,"$elements_chain":"existing"}`
					chain = "existing"
				}
				if encoded {
					data, err := json.Marshal(input)
					if err != nil {
						t.Fatal(err)
					}
					input = string(data)
				}
				raw := fmt.Sprintf(`{"uuid":"u","event":"page","distinct_id":"visitor","timestamp":"2024-01-01T00:00:00Z","properties":%s,"elements_chain":"button <primary>"}`, input)
				row, err := ParsePostHog([]byte(raw), "events")
				if err != nil {
					t.Fatal(err)
				}
				chainJSON, _ := json.Marshal(chain)
				want := `{"$elements_chain":` + string(chainJSON) + `,"decimal":1.2300,"exponent":1e+9999,"html":"\u003c\u003e\u0026","large":9007199254740993,"negative":-0,"nested":{"z":2,"a":1}}`
				if string(row.Event.Properties) != want {
					t.Fatalf("properties=%s want=%s", row.Event.Properties, want)
				}
			})
		}
	}
}

func TestPostHogImportPropertiesPreserveErrorRows(t *testing.T) {
	t.Parallel()
	for _, fields := range []string{`"timestamp":false`, `"timestamp":"invalid"`, `"timestamp":"2024-01-01T00:00:00Z","elements_chain":false`} {
		row, err := ParsePostHog([]byte(`{"uuid":"u","event":"page","distinct_id":"visitor","properties":{"token":"private","number":1.2300},`+fields+`}`), "events")
		if !errors.Is(err, ErrRow) || string(row.Event.Properties) != `{"number":1.2300,"token":"private"}` {
			t.Fatalf("error row changed: properties=%s error=%v", row.Event.Properties, err)
		}
	}
}

func TestPostHogImportPropertiesCookielessIdentifiers(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"visitor", "cookieless_archived"} {
		for _, flag := range []bool{false, true} {
			raw := fmt.Sprintf(`{"uuid":"u","event":"page","distinct_id":%q,"timestamp":"2024-01-01T00:00:00Z","properties":{"cookieless": %t ,"$device_id":"d","$user_id":"u","$anon_distinct_id":"a","$session_id":"s","$window_id":"w","business":"kept"}}`, id, flag)
			row, err := ParsePostHog([]byte(raw), "events")
			if err != nil {
				t.Fatal(err)
			}
			var properties map[string]json.RawMessage
			if err := json.Unmarshal(row.Event.Properties, &properties); err != nil {
				t.Fatal(err)
			}
			scrubbed := flag || strings.HasPrefix(id, "cookieless_")
			for _, key := range []string{"$device_id", "$user_id", "$anon_distinct_id", "$session_id", "$window_id"} {
				if _, exists := properties[key]; exists == scrubbed {
					t.Fatalf("scrubbed=%t property=%s", scrubbed, key)
				}
			}
			if string(properties["business"]) != `"kept"` || row.Event.DistinctID != id {
				t.Fatal("historical actor or business property changed")
			}
		}
	}
}

func TestPostHogImportPersonPropertiesStableUUID(t *testing.T) {
	t.Parallel()
	properties := `{"large":9007199254740993,"decimal":1.2300,"token":"person-trait"}`
	const wantUUID = "porcupine-import-person-v1:c62193ae2ba067592497b46937028e55ba8959de0b519f0f1c3a6f2d713538a8f8c272667e142b0de61188d504591140a79858059c8a93095c74578efcde2d63"
	for _, encoded := range []bool{false, true} {
		input := properties
		if encoded {
			data, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			input = string(data)
		}
		raw := fmt.Sprintf(`{"person_id":"p","distinct_id":"user","person_version":"18446744073709551615","person_distinct_id_version":9,"created_at":"2024-01-01T00:00:00Z","properties":%s}`, input)
		row, err := ParsePostHog([]byte(raw), "persons")
		if err != nil || row.Event.UUID != wantUUID || string(row.Person.Properties) != `{"decimal":1.2300,"large":9007199254740993,"token":"person-trait"}` {
			t.Fatalf("person snapshot changed: uuid=%s error=%v", row.Event.UUID, err)
		}
	}
	for _, suffix := range []string{"", `,"properties":null`} {
		row, err := ParsePostHog([]byte(`{"person_id":"p","distinct_id":"user","person_version":1,"is_deleted":true`+suffix+`}`), "persons")
		const deletedUUID = "porcupine-import-person-v1:28c36cb183fe5b6dcf835bc2d083a12f2f46a96ffb2b4b89a3216674795cad2e2add1f3c4a952f7bcdcaf843f7cd814eaf4767dd9862bab6eb234ee0378a7a84"
		if err != nil || row.Event.UUID != deletedUUID || string(row.Person.Properties) != `{}` {
			t.Fatalf("person tombstone changed: uuid=%s error=%v", row.Event.UUID, err)
		}
	}
}
