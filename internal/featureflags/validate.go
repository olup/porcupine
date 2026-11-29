package featureflags

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"unicode"
)

const (
	maxRules      = 64
	maxKeyBytes   = 200
	maxValueBytes = 16 * 1024
)

func Validate(flag Flag) error {
	if !validKey(flag.Key) {
		return fmt.Errorf("flag key must contain 1 to %d bytes without surrounding whitespace or control characters", maxKeyBytes)
	}
	if len(flag.Groups) > maxRules || len(flag.Variants) > maxRules {
		return fmt.Errorf("a flag may have at most %d groups and %d variants", maxRules, maxRules)
	}

	variants := make(map[string]bool, len(flag.Variants))
	total := 0.0
	for i, variant := range flag.Variants {
		if !validKey(variant.Key) || variant.Key == "true" || variant.Key == "false" || variants[variant.Key] {
			return fmt.Errorf("variants[%d].key must be valid, unique and distinct from true and false", i)
		}
		if !validPercentage(variant.RolloutPercentage) {
			return fmt.Errorf("variants[%d].rollout_percentage must be between 0 and 100", i)
		}
		variants[variant.Key] = true
		total += variant.RolloutPercentage
	}
	if total > 100+1e-12 {
		return fmt.Errorf("variant rollout percentages must total at most 100")
	}

	for i, group := range flag.Groups {
		if group.RolloutPercentage != nil && !validPercentage(*group.RolloutPercentage) {
			return fmt.Errorf("groups[%d].rollout_percentage must be between 0 and 100", i)
		}
		if group.Variant != "" && !variants[group.Variant] {
			return fmt.Errorf("groups[%d].variant must name a declared variant", i)
		}
		if len(group.Properties) > maxRules {
			return fmt.Errorf("groups[%d].properties may contain at most %d filters", i, maxRules)
		}
		for j, property := range group.Properties {
			if err := validateProperty(property); err != nil {
				return fmt.Errorf("groups[%d].properties[%d]: %w", i, j, err)
			}
		}
	}

	for key, payload := range flag.Payloads {
		if key != "true" && !variants[key] {
			return fmt.Errorf("payload key %q must be true or a declared variant", key)
		}
		if len(payload) > maxValueBytes || !json.Valid(payload) {
			return fmt.Errorf("payload %q must contain valid JSON of at most %d bytes", key, maxValueBytes)
		}
	}
	return nil
}

func validateProperty(property Property) error {
	if !validKey(property.Key) {
		return fmt.Errorf("property key must contain 1 to %d bytes without surrounding whitespace or control characters", maxKeyBytes)
	}

	switch property.Operator {
	case "is_set", "is_not_set":
		return nil
	case "gt", "gte", "lt", "lte":
		if _, ok := propertyNumber(property.Value); !ok {
			return fmt.Errorf("operator %q requires a finite numeric value", property.Operator)
		}
	case "", "exact", "is_not", "icontains", "not_icontains", "starts_with", "not_starts_with", "ends_with", "not_ends_with":
		if property.Value == nil {
			return fmt.Errorf("operator %q requires a value", property.Operator)
		}
	default:
		return fmt.Errorf("unsupported operator %q", property.Operator)
	}
	encoded, err := json.Marshal(property.Value)
	if err != nil || len(encoded) > maxValueBytes {
		return fmt.Errorf("property value must be JSON of at most %d bytes", maxValueBytes)
	}
	return nil
}

func validPercentage(percentage float64) bool {
	return !math.IsNaN(percentage) && percentage >= 0 && percentage <= 100
}

func validKey(key string) bool {
	return key != "" && len(key) <= maxKeyBytes && strings.TrimSpace(key) == key &&
		!strings.ContainsFunc(key, unicode.IsControl)
}
