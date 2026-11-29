// Package featureflags evaluates classic PostHog release conditions.
package featureflags

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/json"
	"slices"
)

type Flag struct {
	Key                                       string                     `json:"key,omitempty"`
	Active                                    bool                       `json:"active"`
	Groups                                    []Group                    `json:"groups,omitempty"`
	Variants                                  []Variant                  `json:"variants,omitempty"`
	Payloads                                  map[string]json.RawMessage `json:"payloads,omitempty"`
	StopEvaluationAtFirstMatchingConditionSet bool                       `json:"early_exit,omitempty"`
}

type Group struct {
	RolloutPercentage *float64   `json:"rollout_percentage,omitempty"`
	Variant           string     `json:"variant,omitempty"`
	Properties        []Property `json:"properties,omitempty"`
}

type Variant struct {
	Key               string  `json:"key"`
	RolloutPercentage float64 `json:"rollout_percentage"`
}

type Property struct {
	Key      string `json:"key"`
	Operator string `json:"operator,omitempty"`
	Value    any    `json:"value,omitempty"`
}

// Preserve JSON number representations through management validation and storage.
func (p *Property) UnmarshalJSON(data []byte) error {
	type writable Property
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return decoder.Decode((*writable)(p))
}

type Result struct {
	Enabled        bool
	Variant        string
	Payload        json.RawMessage
	ConditionIndex *int
}

// Evaluate applies the release conditions in order. Person properties supplied by
// the caller form the complete matching context. An explicit distinct_id property
// overrides the implicit matching property without changing the bucketing ID.
func Evaluate(flag Flag, distinctID string, properties map[string]any) Result {
	if !flag.Active {
		return Result{}
	}

	for i, group := range flag.Groups {
		if !matchesProperties(group.Properties, distinctID, properties) {
			continue
		}
		if group.RolloutPercentage != nil && *group.RolloutPercentage != 100 &&
			bucket(flag.Key, distinctID, "") > *group.RolloutPercentage/100 {
			if flag.StopEvaluationAtFirstMatchingConditionSet {
				return Result{ConditionIndex: &i}
			}
			continue
		}

		variant := group.Variant
		if variant == "" || !slices.ContainsFunc(flag.Variants, func(v Variant) bool { return v.Key == variant }) {
			variant = ""
			if len(flag.Variants) != 0 {
				variant = selectVariant(bucket(flag.Key, distinctID, "variant"), flag.Variants)
			}
		}
		payloadKey := variant
		if payloadKey == "" {
			payloadKey = "true"
		}
		return Result{Enabled: true, Variant: variant, Payload: flag.Payloads[payloadKey], ConditionIndex: &i}
	}
	return Result{}
}

// bucket ports the SHA-1 calculation in posthog-go and the Rust flag service's
// empty-identifier behavior. See NOTICE.md for the upstream sources and licenses.
func bucket(key, distinctID, salt string) float64 {
	if distinctID == "" {
		return 0
	}
	digest := sha1.Sum([]byte(key + "." + distinctID + salt))
	const longScale = 0xfffffffffffffff
	return float64(binary.BigEndian.Uint64(digest[:8])>>4) / longScale
}

func selectVariant(hash float64, variants []Variant) string {
	var cumulative float64
	for _, variant := range variants {
		cumulative += variant.RolloutPercentage / 100
		if hash < cumulative {
			return variant.Key
		}
	}
	return ""
}
